[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$Folder,
      [Parameter(Mandatory=$true)][string]$Python,
      [switch]$VerifyOnly)
$ErrorActionPreference="Stop"
$name='Creeperman-D140-ledger-daily'
$actual=(Get-Item -LiteralPath $Folder).FullName
$exe=(Get-Item -LiteralPath $Python).FullName
if ($Folder -ne $actual -or $exe -ne $Python -or $actual.Contains('"') -or $exe.Contains('"')){throw "Invalid paths"}
if (!(Get-Acl -LiteralPath $Folder).AreAccessRulesProtected){throw 'The ledger directory must have separate access permissions.'}
$script=(Get-Item -LiteralPath (Join-Path $actual 'pull-ledger.py')).FullName
$config=(Get-Item -LiteralPath (Join-Path $actual 'settings.json')).FullName
$who=[Security.Principal.WindowsIdentity]::GetCurrent().Name
$cmd='-IB "'+$script+'" --config "'+$config+'"'
$found=Get-ScheduledTask -TaskName $name -TaskPath '\' -ErrorAction SilentlyContinue
if (!$found -and !$VerifyOnly) {
    $daily=New-ScheduledTaskTrigger -Daily -At '00:05'
    $session=New-ScheduledTaskTrigger -AtLogOn -User $who
    $principal=New-ScheduledTaskPrincipal -UserId $who -LogonType Interactive -RunLevel Limited
    $action=New-ScheduledTaskAction -Execute $exe -Argument $cmd -WorkingDirectory $actual
    $settings=New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit (New-TimeSpan -Hours 1) -MultipleInstances IgnoreNew -RestartCount 12 -RestartInterval (New-TimeSpan -Minutes 15)
    Register-ScheduledTask -TaskName $name -TaskPath '\' -Trigger @($daily,$session) -Action $action -Principal $principal -Settings $settings -Description 'Pull the published D140 ledger once per local calendar day over the existing pinned Tailnet SSH route. No upload or settlement.' | Out-Null
}
$task=Get-ScheduledTask -TaskName $name -TaskPath '\'
if ($task.Actions.Count -ne 1 -or $task.Actions[0].Execute -ne $exe -or $task.Actions[0].Arguments -ne $cmd -or $task.Actions[0].WorkingDirectory -ne $actual -or !$task.Settings.StartWhenAvailable -or !$task.Settings.Enabled -or $task.Principal.RunLevel -ne 'Limited' -or $task.Triggers.Count -ne 2){throw 'Unexpected task definition'}
if(!$VerifyOnly){Start-ScheduledTask -TaskName $name -TaskPath '\'}
$task | Get-ScheduledTaskInfo | Select-Object TaskName,LastTaskResult,LastRunTime,NextRunTime,NumberOfMissedRuns
