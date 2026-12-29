<#
.SYNOPSIS
  Stop Muse2API HadesDev99 Gateway and its Rust Noise Worker scoped to this directory.
#>
$ErrorActionPreference = "Continue"

$gwDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$bindPort = 18611
$envFile = Join-Path $gwDir ".env"
if (Test-Path $envFile) {
  foreach ($line in Get-Content -Path $envFile -Encoding UTF8) {
    $trimmed = $line.Trim()
    if ($trimmed -match "^MUSE2API_PORT=(\d+)$") { $bindPort = [int]$Matches[1] }
  }
}

$procs = Get-CimInstance Win32_Process | Where-Object {
  ($_.CommandLine -like "*$gwDir*" -and $_.CommandLine -like "*$bindPort*") -or
  ($_.ExecutablePath -like "*$gwDir*muse-noise-worker.exe*")
}

if (-not $procs) {
  Write-Host "No running Muse2API Gateway or Rust Noise Worker processes found for $gwDir"
  exit 0
}

foreach ($p in $procs) {
  Write-Host "Stopping Muse2API process PID=$($p.ProcessId) ($($p.Name))"
  Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}
