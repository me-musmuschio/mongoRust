# Start MongoRust on Windows.
# Usage (PowerShell):
#   powershell -ExecutionPolicy Bypass -File .\MongoDB-Rust\start-mr.ps1
#
# Optional env vars:
#   MONGORUST_HOST=127.0.0.1
#   MONGORUST_PORT=27018
#   MONGORUST_DATA_DIR=.\data
#   MONGORUST_BIN=.\target\release\mongorust.exe

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RootDir = Resolve-Path (Join-Path $ScriptDir "..")

$HostAddr = if ($env:MONGORUST_HOST) { $env:MONGORUST_HOST } else { "127.0.0.1" }
$Port = if ($env:MONGORUST_PORT) { $env:MONGORUST_PORT } else { "27018" }
$DataDir = if ($env:MONGORUST_DATA_DIR) { $env:MONGORUST_DATA_DIR } else { (Join-Path $RootDir "data") }
$Bin = if ($env:MONGORUST_BIN) { $env:MONGORUST_BIN } else { (Join-Path $RootDir "target\release\mongorust.exe") }

if (-not (Test-Path $Bin)) {
  Write-Error "Binary not found: $Bin`nBuild first: .\MongoDB-Rust\setup.ps1"
}

New-Item -ItemType Directory -Force -Path $DataDir | Out-Null

Write-Host "Starting MongoRust..."
Write-Host "  host: $HostAddr"
Write-Host "  port: $Port"
Write-Host "  data: $DataDir"
Write-Host "  bin : $Bin"
Write-Host ""
Write-Host "Connect: mongodb://$HostAddr`:$Port/?directConnection=true"
Write-Host ""

& $Bin --host $HostAddr --port $Port --data-dir $DataDir
