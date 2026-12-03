$ErrorActionPreference='Stop'
$pidPath=Join-Path $PSScriptRoot '.runtime\server.pid'
if (Test-Path -LiteralPath $pidPath) {
    $serverProcessId=[int](Get-Content -LiteralPath $pidPath)
    $process=Get-CimInstance Win32_Process -Filter "ProcessId=$serverProcessId" -ErrorAction SilentlyContinue
    if ($process -and $process.CommandLine -like '*uvicorn*v4app.app:app*' -and $process.ExecutablePath -eq (Join-Path $PSScriptRoot '.venv\Scripts\python.exe')) {
        Stop-Process -Id $serverProcessId
        Write-Output 'Stopped v4 server.'
    }
    Remove-Item -LiteralPath $pidPath
}
