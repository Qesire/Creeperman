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
$opticalConfig = $null
if ($settings.optical_config) {
    $opticalConfig = [string]$settings.optical_config
    if (-not [IO.Path]::IsPathRooted($opticalConfig)) {
        $opticalConfig = Join-Path (Split-Path -Parent $configPath) $opticalConfig
    }
}

function Get-NodeProcess([string]$role) {
    $file = Join-Path $statePath "$role.process.json"
    if (-not (Test-Path -LiteralPath $file)) {return}
    $record = Get-Content -Raw -LiteralPath $file | ConvertFrom-Json
    if ($role -eq 'optical') {
        $heartbeatPath = Join-Path $statePath "optical-$($record.instance).heartbeat.json"
        if (Test-Path -LiteralPath $heartbeatPath) {
            $beat = Get-Content -Raw -LiteralPath $heartbeatPath | ConvertFrom-Json
            $runtimePid = [int]$beat.pid
            if ($runtimePid -ne $record.pid) {
                $child = Get-CimInstance Win32_Process -Filter "ProcessId=$runtimePid"
                if ($child.ParentProcessId -eq $record.pid) {
                    $observed = Get-Process -Id $runtimePid -ErrorAction SilentlyContinue
                    if ($null -ne $observed) {
                        $record.pid = $observed.Id
                        $record.ticks = $observed.StartTime.ToUniversalTime().Ticks.ToString()
                        $record.exe = $observed.Path
                        [IO.File]::WriteAllText("$file.tmp", ($record | ConvertTo-Json))
                        [IO.File]::Replace("$file.tmp", $file, "$file.previous")
                    }
                }
            }
        }
    }
    $proc = Get-Process -Id $record.pid -ErrorAction SilentlyContinue
    if ($null -ne $proc -and $proc.StartTime.ToUniversalTime().Ticks.ToString() -eq $record.ticks -and $proc.Path -eq $record.exe) {
        return $proc
    }
}
function Start-NodeProcess([string]$role, [string]$bin, [string[]]$arguments) {
    $log = Join-Path $statePath ("$role-" + [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss-ffff'))
    $instance = [Guid]::NewGuid().ToString('N')
    if ($role -eq 'optical') {
        $arguments += @('--stop-file', (Join-Path $statePath "stop-optical-$instance"),
                        '--heartbeat', (Join-Path $statePath "optical-$instance.heartbeat.json"))
    } elseif ($role -ne 'server') {$arguments += @('--instance', $instance)}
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
        if ($role -eq 'optical') {
            $info.config = $opticalConfig
            $info.config_sha256 = $opticalHash
            $info.runtime_sha256 = $opticalRuntime
        }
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
    foreach ($role in @('optical','edge','hub')) {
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
function Get-OpticalStatus {
    $proc = Get-NodeProcess 'optical'
    $report = [ordered]@{configured=[bool]$opticalConfig; process_running=($null -ne $proc); pid=$null; heartbeat=$null}
    if ($proc) {$report.pid = $proc.Id}
    $recordPath = Join-Path $statePath 'optical.process.json'
    if (Test-Path -LiteralPath $recordPath) {
        $record = Get-Content -Raw -LiteralPath $recordPath | ConvertFrom-Json
        $file = Join-Path $statePath "optical-$($record.instance).heartbeat.json"
        if (Test-Path -LiteralPath $file) {
            # The crawler atomically replaces this file while Status can be reading it.
            $shared = [IO.FileShare]::ReadWrite -bor [IO.FileShare]::Delete
            $reader = [IO.StreamReader]::new([IO.File]::Open($file, 'Open', 'Read', $shared))
            try {$beat = $reader.ReadToEnd() | ConvertFrom-Json} finally {$reader.Dispose()}
            if ($beat.pid -eq $record.pid) {
                $report.heartbeat = $beat
                $report.heartbeat_age_seconds = [Math]::Max(0, [Math]::Round(([DateTime]::UtcNow - [IO.File]::GetLastWriteTimeUtc($file)).TotalSeconds, 1))
            }
        }
    }
    return $report
}
# The role-composed runtime uses one lifecycle implementation on Linux and Windows.
# Drain only legacy processes whose saved PID, start time and image still match.
if ($settings.runtime -in @('crawler','optical')) {
    try {
        if ($Action -eq 'Start' -or $Action -eq 'Stop') {
            $migrationLock = [IO.File]::Open((Join-Path $statePath 'lifecycle.lock'), 'OpenOrCreate','ReadWrite','None')
            try {Stop-NodeRoles @('edge','hub','server')} finally {$migrationLock.Dispose()}
        }
        & $settings.python -B -m creeperman.node_supervisor --config $configPath ($Action.ToLowerInvariant())
        if ($LASTEXITCODE -ne 0) {throw 'The configured crawler service operation failed. Inspect its component logs.'}
    } finally {
        $env:PYTHONPATH = $previousPythonPath
    }
    return
}
$lock = $null
try {
    $lock = [IO.File]::Open((Join-Path $statePath 'lifecycle.lock'), 'OpenOrCreate','ReadWrite','None')
    if ($Action -eq 'Stop') {
        Stop-NodeRoles ($nodeRoles + 'optical')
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
            $optical = Get-NodeProcess 'optical'
            if ($opticalConfig) {
                $opticalConfig = (Resolve-Path -LiteralPath $opticalConfig).Path
                $algorithm = [Security.Cryptography.SHA256]::Create()
                try {
                    $stream = [IO.File]::OpenRead($opticalConfig)
                    try {$opticalHash = [BitConverter]::ToString($algorithm.ComputeHash($stream)).Replace('-', '')}
                    finally {$stream.Dispose()}
                } finally {$algorithm.Dispose()}
                # Start must also replace a pre-upgrade consumer when its JSON is unchanged.
                $opticalRuntime = & $settings.python -B -c "from pathlib import Path; from creeperman.catalog_service import runtime_fingerprint; import sys; print(runtime_fingerprint(Path(sys.argv[1])))" $opticalConfig
                if ($LASTEXITCODE -ne 0) {throw "Could not validate the optical runtime and catalog seeds."}
                if ($optical) {
                    $record = Get-Content -Raw -LiteralPath (Join-Path $statePath 'optical.process.json') | ConvertFrom-Json
                    if ($record.config -ne $opticalConfig -or $record.config_sha256 -ne $opticalHash -or $record.runtime_sha256 -ne $opticalRuntime) {
                        & $settings.python -B -c "from pathlib import Path; from creeperman.optical_watch import read_config; import sys; read_config(Path(sys.argv[1]))" $opticalConfig
                        if ($LASTEXITCODE -ne 0) {throw "Invalid new optical configuration; the existing consumer is still running."}
                        Stop-NodeRoles @('optical')
                        $optical = $null
                    }
                }
                if (-not $optical) {
                    Start-NodeProcess 'optical' $settings.python @('-B','-m','creeperman.optical_watch',
                        '--db',(Join-Path $statePath 'optical-frontier.sqlite'),'follow','--config',$opticalConfig)
                    $startedRoles += 'optical'
                }
                $deadline = [DateTime]::UtcNow.AddSeconds(30)
                do {
                    $activity = Get-OpticalStatus
                    if (-not $activity.process_running) {throw "Optical directory consumer exited. Inspect optical-*.err.log."}
                    if ($activity.heartbeat) {break}
                    if ([DateTime]::UtcNow -ge $deadline) {throw "Optical directory consumer has not published its first heartbeat."}
                    Start-Sleep -Milliseconds 100
                } while ($true)
            } elseif ($optical) {Stop-NodeRoles @('optical')}
        }
        foreach ($role in $nodeRoles) {
            if ($null -eq (Get-NodeProcess $role)) {throw "Local $role is stopped."}
        }
        $readiness = & $settings.python -B -m creeperman.local_node --config $configPath status --ready-timeout 40
        if ($LASTEXITCODE -ne 0) {throw 'Worker registration failed. Inspect the role error logs.'}
        $report = ($readiness -join "`n") | ConvertFrom-Json
        $activity = Get-OpticalStatus
        $report | Add-Member -NotePropertyName optical -NotePropertyValue $activity
        $report | ConvertTo-Json -Depth 25
        if ($opticalConfig -and -not $activity.process_running) {throw 'Optical directory consumer is stopped.'}
    }
} catch {
    if ($startedRoles.Count -gt 0) {Stop-NodeRoles $startedRoles}
    throw
} finally {
    if ($null -ne $lock) {$lock.Dispose()}
    $env:PYTHONPATH = $previousPythonPath
}
