param([switch]$NoBrowser)
$ErrorActionPreference = 'Stop'
$projectRoot = $PSScriptRoot
$runtimeRoot = Join-Path $projectRoot '.runtime'
$pythonPath = Join-Path $projectRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $pythonPath)) { throw 'Run uv sync in this folder first.' }
New-Item -ItemType Directory -Path $runtimeRoot -Force | Out-Null
$v4Port = if ($env:V4_PORT) { [int]$env:V4_PORT } else { 8844 }
$v4Url = "http://127.0.0.1:$v4Port"
$ready = $false
try { $h = Invoke-RestMethod "$v4Url/api/health" -TimeoutSec 12; $ready = $h.version -eq '4.0.0' } catch { }
if (-not $ready) {
    $env:PYTHONIOENCODING = 'utf-8'
    $server = Start-Process -FilePath $pythonPath -ArgumentList @('-m','uvicorn','v4app.app:app','--host','127.0.0.1','--port',"$v4Port",'--no-access-log') -WorkingDirectory $projectRoot -WindowStyle Hidden -RedirectStandardOutput (Join-Path $runtimeRoot 'server.log') -RedirectStandardError (Join-Path $runtimeRoot 'server-error.log') -PassThru
    Set-Content -LiteralPath (Join-Path $runtimeRoot 'server.pid') -Value $server.Id -Encoding ascii
    for ($attempt=0; $attempt -lt 30; $attempt++) {
        Start-Sleep -Milliseconds 1000
        if ($server.HasExited) { throw "v4 failed to start. See $runtimeRoot\server-error.log" }
        try { $h=Invoke-RestMethod "$v4Url/api/health" -TimeoutSec 3; if ($h.version -eq '4.0.0') { $ready=$true; break } } catch { }
    }
}
if (-not $ready) { throw 'v4 startup timed out. Inspect .runtime/server-error.log.' }
Write-Output "v4 ready: $v4Url"
if (-not $NoBrowser) { Start-Process $v4Url }
