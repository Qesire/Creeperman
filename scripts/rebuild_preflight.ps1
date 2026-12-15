[CmdletBinding()]
param(
    [string]$Snapshot,
    [string]$OutputFile,
    [string]$Baseline,
    [string]$Merged
)
$ErrorActionPreference = 'Stop'
$Project = Split-Path -Parent $PSScriptRoot
$Working = Join-Path $Project 'work/preflight-20261212'
if (!$Snapshot) { $Snapshot = Join-Path $Working 'frozen' }
if (!$OutputFile) { $OutputFile = Join-Path $Working ('Creeperman_Preflight_' + (Get-Date -Format 'yyyyMMdd_HHmmss') + '.7z') }
$Interpreter = Join-Path $Project '.venv/Scripts/python.exe'
$ParametersForBuild = @('-B','-X','utf8','-u',(Join-Path $PSScriptRoot 'build_preflight.py'),$Snapshot,$OutputFile)
if ($Baseline) { $ParametersForBuild += @('--baseline',$Baseline) }
if ($Merged) { $ParametersForBuild += @('--merged',$Merged) }
& $Interpreter @ParametersForBuild
if ($LASTEXITCODE -ne 0) { throw "Preflight failed with code $LASTEXITCODE" }

