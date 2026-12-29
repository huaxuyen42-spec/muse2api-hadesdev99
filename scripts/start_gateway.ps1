<#
.SYNOPSIS
  Start Muse2API HadesDev99 Gateway (v2.2.1-compat) in background on Windows.
.DESCRIPTION
  Portable PowerShell template script. Reads MUSE2API_HOST and MUSE2API_PORT
  from `.env` in the repository root (defaults: 127.0.0.1:18611), sets
  PYTHONPATH to `<repo>\src;<repo>`, isolates TEMP/TMP under `<repo>\tmp`,
  launches uvicorn hidden, and waits up to 15s for `/healthz`.
#>
$ErrorActionPreference = "Stop"

$gwDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$venvPy = Join-Path $gwDir ".venv\Scripts\python.exe"
if (-not (Test-Path $venvPy)) {
  throw "Virtual environment Python not found at $venvPy. Run: python -m venv .venv && .\.venv\Scripts\pip install -r requirements.txt"
}

# Read host/port from .env if present (defaults match .env.flowkit.production.example)
$bindHost = "127.0.0.1"
$bindPort = 18611
$envFile = Join-Path $gwDir ".env"
if (Test-Path $envFile) {
  foreach ($line in Get-Content -Path $envFile -Encoding UTF8) {
    $trimmed = $line.Trim()
    if (-not $trimmed -or $trimmed.StartsWith("#")) { continue }
    if ($trimmed -match "^MUSE2API_HOST=(.+)$") { $bindHost = $Matches[1].Trim().Trim('"').Trim("'") }
    if ($trimmed -match "^MUSE2API_PORT=(\d+)$") { $bindPort = [int]$Matches[1] }
  }
}
$healthHost = if ($bindHost -eq "0.0.0.0") { "127.0.0.1" } else { $bindHost }

New-Item -ItemType Directory -Force -Path `
  (Join-Path $gwDir "logs"), `
  (Join-Path $gwDir "data"), `
  (Join-Path $gwDir "profiles"), `
  (Join-Path $gwDir "tmp") | Out-Null

$existing = Get-NetTCPConnection -LocalPort $bindPort -State Listen -ErrorAction SilentlyContinue
if ($existing) {
  Write-Host "Muse2API Gateway already listening on http://${healthHost}:${bindPort} (PID=$($existing[0].OwningProcess))"
  exit 0
}

$outLog = Join-Path $gwDir "logs\gateway.out.log"
$errLog = Join-Path $gwDir "logs\gateway.err.log"
$tmpDir = Join-Path $gwDir "tmp"
$pyPath = "$gwDir\src;$gwDir"

$cmd = "cmd.exe /c `"set PYTHONUTF8=1&& set PYTHONIOENCODING=utf-8&& set PYTHONPATH=$pyPath&& set TEMP=$tmpDir&& set TMP=$tmpDir&& set MUSE2API_HOME=$gwDir&& `"$venvPy`" -m uvicorn muse2api.app:app --host $bindHost --port $bindPort >> `"$outLog`" 2>> `"$errLog`"`""

$si = New-CimInstance -ClassName Win32_ProcessStartup -ClientOnly -Property @{ ShowWindow = [uint16]0 }
$res = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
  CommandLine = $cmd
  CurrentDirectory = $gwDir
  ProcessStartupInformation = $si
}
if ($res.ReturnValue -ne 0) {
  throw "Win32_Process.Create failed with code $($res.ReturnValue)"
}

for ($i = 0; $i -lt 60; $i++) {
  Start-Sleep -Milliseconds 250
  try {
    $r = Invoke-RestMethod -Uri "http://${healthHost}:${bindPort}/healthz" -TimeoutSec 2
    if ($r.status -eq "ok") {
      Write-Host "Muse2API Gateway READY on http://${healthHost}:${bindPort} (LauncherPID=$($res.ProcessId))"
      exit 0
    }
  } catch {}
}

throw "Muse2API Gateway failed to start within 15s. Check $errLog"
