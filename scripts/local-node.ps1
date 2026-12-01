param(
    [Parameter(Mandatory=$true)][ValidateSet('Start','Status','Stop')][string]$Action,
    [Parameter(Mandatory=$true)][string]$Config
)
$ErrorActionPreference = 'Stop'
$configPath = (Resolve-Path -LiteralPath $Config).Path
$settings = Get-Content -Raw -Encoding UTF8 -LiteralPath $configPath | ConvertFrom-Json
$statePath = (Resolve-Path -LiteralPath $settings.state).Path
$repoPath = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$previousPythonPath = $env:PYTHONPATH
$env:PYTHONPATH = Join-Path $repoPath 'src'
$nodeRoles = @('server','hub','edge')
$startedRoles = @()

function Get-NodeProcess([string]$role) {
    $file = Join-Path $statePath "$role.process.json"
    if (-not (Test-Path -LiteralPath $file)) {return}
    $record = Get-Content -Raw -LiteralPath $file | ConvertFrom-Json
    $proc = Get-Process -Id $record.pid -ErrorAction SilentlyContinue
    if ($null -ne $proc -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $record.ticks -and $proc.Path -eq $record.exe) {
        return $proc
    }
}
function Start-NodeProcess([string]$role, [string]$bin, [string[]]$arguments) {
    $log = Join-Path $statePath ("$role-" + [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss-ffff'))
    $instance = [Guid]::NewGuid().ToString('N')
    if ($role -ne 'server') {$arguments += @('--instance', $instance)}
    $quoted = foreach ($arg in $arguments) { '"' + $arg + '"' }
    $proc = Start-Process -FilePath $bin -ArgumentList ($quoted -join ' ') -PassThru -WindowStyle Hidden -WorkingDirectory $repoPath -RedirectStandardOutput "$log.out.log" -RedirectStandardError "$log.err.log"
    try {
        # Start-Process can return before Windows exposes the executable path.
        # Publish the PID record only after an independent lookup sees the image.
        $expectedImage = (Resolve-Path -LiteralPath $bin).Path
        $deadline = [DateTime]::UtcNow.AddSeconds(5)
        do {
            if ($proc.HasExited) {throw "Process $role exited at launch. See $log.err.log"}
            $observed = Get-Process -Id $proc.Id -ErrorAction SilentlyContinue
            if ($null -ne $observed -and $observed.Path -eq $expectedImage) {break}
            if ([DateTime]::UtcNow -ge $deadline) {throw "Could not verify the executable for $role."}
            Start-Sleep -Milliseconds 100
        } while ($true)
        $info = @{pid=$proc.Id; ticks=$observed.StartTime.ToUniversalTime().Ticks.ToString(); exe=$expectedImage; log=$log; instance=$instance}
        $file = Join-Path $statePath "$role.process.json"
        [IO.File]::WriteAllText("$file.tmp", ($info | ConvertTo-Json))
        if ([IO.File]::Exists($file)) {[IO.File]::Replace("$file.tmp", $file, "$file.previous")}
        else {[IO.File]::Move("$file.tmp", $file)}
    } catch {
        if ($role -ne 'server') {[IO.File]::WriteAllText((Join-Path $statePath "stop-$role-$instance"),'')}
        elseif (-not $proc.HasExited) {$proc.Kill()}
        throw
    }
}
function Test-NodePort {
    $socket = New-Object Net.Sockets.TcpClient
    try {return $socket.ConnectAsync('127.0.0.1', [int]$settings.port).Wait(500) -and $socket.Connected}
    catch {return $false}
    finally {$socket.Dispose()}
}
function Stop-NodeRoles([string[]]$roles) {
    $draining = @()
    foreach ($role in @('edge','hub')) {
        if ($roles -notcontains $role) {continue}
        $proc = Get-NodeProcess $role
        if ($null -ne $proc) {
            $record = Get-Content -Raw -LiteralPath (Join-Path $statePath "$role.process.json") | ConvertFrom-Json
            [IO.File]::WriteAllText((Join-Path $statePath "stop-$role-$($record.instance)"), '')
            $draining += $proc
        }
    }
    foreach ($proc in $draining) {
        if (-not $proc.WaitForExit(150000)) {throw "Worker $($proc.Id) is still draining. Retry Stop after the activity finishes."}
    }
    if ($roles -contains 'server') {
        $proc = Get-NodeProcess 'server'
        if ($null -ne $proc) {$proc.Kill(); $proc.WaitForExit()}
    }
}
$lock = $null
try {
    $lock = [IO.File]::Open((Join-Path $statePath 'lifecycle.lock'), 'OpenOrCreate','ReadWrite','None')
    if ($Action -eq 'Stop') {
        Stop-NodeRoles $nodeRoles
        Write-Output 'Local node stopped.'
    } else {
        if ($Action -eq 'Start') {
            if (-not $settings.temporal_cli) {
                throw 'Set temporal_cli in the node configuration to the Temporal CLI executable before starting the service.'
            }
            if ($null -eq (Get-NodeProcess 'server')) {
                if (Test-NodePort) {throw "Configured port already has another owner."}
                Start-NodeProcess 'server' $settings.temporal_cli @('server','start-dev','--ip','127.0.0.1','--port',"$($settings.port)",'--headless','--db-filename',(Join-Path $statePath 'temporal.sqlite'))
                $startedRoles += 'server'
            }
            $deadline = [DateTime]::UtcNow.AddSeconds(45)
            do {
                if ($null -eq (Get-NodeProcess 'server')) {throw 'Temporal exited. Inspect the server error log.'}
                if (Test-NodePort) {
                    & $settings.temporal_cli operator cluster health --address "127.0.0.1:$($settings.port)" --command-timeout 2s *> $null
                    if ($LASTEXITCODE -eq 0) {break}
                }
                if ([DateTime]::UtcNow -ge $deadline) {throw 'Temporal readiness timed out.'}
                Start-Sleep -Milliseconds 500
            } while ($true)
            foreach ($role in @('hub','edge')) {
                if ($null -eq (Get-NodeProcess $role)) {
                    Start-NodeProcess $role $settings.python @('-B','-m','creeperman.local_node','--config',$configPath,"serve-$role")
                    $startedRoles += $role
                }
            }
        }
        foreach ($role in $nodeRoles) {
            if ($null -eq (Get-NodeProcess $role)) {throw "Local $role is stopped."}
        }
        & $settings.python -B -m creeperman.local_node --config $configPath status --ready-timeout 40
        if ($LASTEXITCODE -ne 0) {throw 'Worker registration failed. Inspect the role error logs.'}
    }
} catch {
    if ($startedRoles.Count -gt 0) {Stop-NodeRoles $startedRoles}
    throw
} finally {
    if ($null -ne $lock) {$lock.Dispose()}
    $env:PYTHONPATH = $previousPythonPath
}
