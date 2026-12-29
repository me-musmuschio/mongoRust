# MongoRust Windows setup/build script.
# Builds the release binary (non-AVX config comes from .cargo/config.toml).
#
# Usage (PowerShell):
#   powershell -ExecutionPolicy Bypass -File .\MongoDB-Rust\setup.ps1
#
# Notes:
# - Requires Rust toolchain (cargo). Install from https://rustup.rs
# - On Windows you may need the MSVC build tools / a working Rust target.
#   (This repo was also built with a GNU+Zig workaround on some machines.)

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$RootDir = Resolve-Path (Join-Path $ScriptDir "..")

Write-Host "==> MongoRust setup (Windows)"
Write-Host "    source: $RootDir"

if (-not (Get-Command cargo -ErrorAction SilentlyContinue)) {
  Write-Error "cargo not found. Install Rust from https://rustup.rs then rerun."
}

Set-Location $RootDir

Write-Host "==> Building release binary..."
cargo build --release

$bin = Join-Path $RootDir "target\release\mongorust.exe"
if (-not (Test-Path $bin)) {
  throw "Build finished but binary not found: $bin"
}

New-Item -ItemType Directory -Force -Path (Join-Path $RootDir "data") | Out-Null

Write-Host ""
Write-Host "==> Done."
Write-Host "Binary: $bin"
Write-Host "Run   : .\MongoDB-Rust\start-mr.ps1"
Write-Host "Connect: mongodb://127.0.0.1:27018/?directConnection=true"
