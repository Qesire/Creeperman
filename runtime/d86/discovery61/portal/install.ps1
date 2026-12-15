$ErrorActionPreference="Stop"
$Target = 'G:\Creeperman\.venv\Scripts\pythonw.exe'
$App = Join-Path $PSScriptRoot 'app.py'
$Icon = Join-Path $PSScriptRoot 'leaf.ico'
if (!(Test-Path -LiteralPath $Target)) { throw 'Python runtime missing' }
Add-Type -AssemblyName System.Drawing
$img = [System.Drawing.Bitmap]::new(64,64)
$g = [System.Drawing.Graphics]::FromImage($img)
$g.SmoothingMode='AntiAlias'
$green = [System.Drawing.SolidBrush]::new([System.Drawing.ColorTranslator]::FromHtml('#103f39'))
$light = [System.Drawing.SolidBrush]::new([System.Drawing.ColorTranslator]::FromHtml('#bbf3d1'))
$g.FillRectangle($green,1,1,62,62)
$g.FillRectangle($light,15,34,8,17)
$g.FillRectangle($light,28,24,8,27)
$g.FillRectangle($light,41,12,8,39)
$handle = $img.GetHicon()
$i=[System.Drawing.Icon]::FromHandle($handle)
$f=[IO.File]::Create($Icon)
try { $i.Save($f) } finally { $f.Dispose();$i.Dispose();$g.Dispose();$img.Dispose();$green.Dispose();$light.Dispose() }
$desktop=[Environment]::GetFolderPath('DesktopDirectory')
$lnk=Join-Path $desktop 'Creeperman Worker.lnk'
$ws=New-Object -ComObject WScript.Shell
$sc=$ws.CreateShortcut($lnk)
if ((Test-Path -LiteralPath $lnk) -and ($sc.TargetPath -ne $Target -or !$sc.Arguments.Contains($App))) { throw "Different shortcut exists" }
$sc.TargetPath=$Target
$sc.Arguments='-B -X utf8 "'+$App+'"'
$sc.WorkingDirectory=$PSScriptRoot
$sc.IconLocation=$Icon+',0'
$sc.Description='采集仪表盘与本机 Worker 控制'
$sc.Save()
Write-Output $lnk
