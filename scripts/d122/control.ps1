param([ValidateSet('check','start','pause','status','rollback')][string]$Action='status',
      [string]$Python='python')
$ErrorActionPreference='Stop'
$runtime=if($env:CREEPERMAN_BRIDGE_RUN_DIR){$env:CREEPERMAN_BRIDGE_RUN_DIR}else{Join-Path $PSScriptRoot 'run'}
New-Item -Path $runtime -ItemType Directory -Force | Out-Null
$flag=Join-Path $runtime 'pause'
$app=Join-Path $PSScriptRoot 'host.py'
if($Action -eq 'check') { & $Python -B $app check; exit $LASTEXITCODE }
if($Action -eq 'pause' -or $Action -eq 'rollback'){
    [System.IO.File]::WriteAllText($flag,'pause')
    if($Action -eq 'rollback'){
        & $Python -B (Join-Path $PSScriptRoot 'manage.py') stop-watch
        if($LASTEXITCODE -ne 0){throw 'Local pause requested. Verify cloud control switch and scheduler separately.'}
    }
    for($n=0;$n -lt 90;$n++){
        if((& $Python -B $app active) -eq 'stopped'){break}
        Start-Sleep -Seconds 2
    }
}
if($Action -eq 'start'){
    & $Python -B $app check
    if($LASTEXITCODE -ne 0){throw 'Missing W5 dependencies'}
    if((& $Python -B $app active) -ne 'stopped'){throw 'W5 bridge already running or draining'}
    if(Test-Path -LiteralPath $flag){Remove-Item -LiteralPath $flag}
    $process=Start-Process -FilePath $Python -ArgumentList @('-B',('"{0}"' -f $app)) -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -PassThru
    Start-Sleep -Seconds 3
    if($process.HasExited){throw 'Failed to start W5'}
}
& $Python -B $app active
$status=Join-Path $runtime 'status.json'
if(Test-Path -LiteralPath $status){Get-Content -LiteralPath $status -Raw}
