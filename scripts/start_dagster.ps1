# Keeps Dagster (webserver + daemon) running so the WEEKLY schedule fires.
#
# Registered as a Windows logon task by scripts/register_weekly_task.ps1. It:
#   1. starts Docker Desktop if needed and waits for the engine,
#   2. starts the Postgres + object-storage containers and waits for Postgres,
#   3. runs `dagster dev` (UI http://127.0.0.1:3000 + scheduler daemon) and restarts it
#      if it ever exits.
# A run missed while the PC was off is launched by the daemon as soon as it is back up.
# Logs: logs/start_dagster.log (this script), logs/dagster-<date>.log (Dagster output).

$ErrorActionPreference = 'Continue'
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root
$LogDir = Join-Path $Root 'logs'
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$ScriptLog = Join-Path $LogDir 'start_dagster.log'

function Write-Log([string]$Message) {
    "$(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') $Message" | Out-File -FilePath $ScriptLog -Append -Encoding utf8
}

# Only one copy at a time (two daemons would launch every scheduled run twice)
$mutex = New-Object System.Threading.Mutex($false, 'Local\PropertyEtlDagster')
if (-not $mutex.WaitOne(0)) {
    Write-Log 'another instance is already running - exit'
    exit 0
}

function Test-Docker {
    & docker info *> $null
    return ($LASTEXITCODE -eq 0)
}

function Start-Infrastructure {
    if (-not (Test-Docker)) {
        $desktop = Join-Path $env:ProgramFiles 'Docker\Docker\Docker Desktop.exe'
        if (Test-Path $desktop) {
            Write-Log 'starting Docker Desktop'
            Start-Process -FilePath $desktop | Out-Null
        }
        $deadline = (Get-Date).AddMinutes(5)
        while (-not (Test-Docker)) {
            if ((Get-Date) -gt $deadline) { Write-Log 'Docker engine not ready after 5 min'; return $false }
            Start-Sleep -Seconds 5
        }
    }
    Write-Log 'docker compose up -d'
    & docker compose --env-file .env up -d *> $null
    $deadline = (Get-Date).AddMinutes(3)
    while ((& docker inspect -f '{{.State.Health.Status}}' property_etl_postgres 2>$null) -ne 'healthy') {
        if ((Get-Date) -gt $deadline) { Write-Log 'Postgres not healthy after 3 min'; return $false }
        Start-Sleep -Seconds 3
    }
    Write-Log 'infrastructure ready'
    return $true
}

$env:DAGSTER_HOME = Join-Path $Root 'dagster_home'
$env:PYTHONIOENCODING = 'utf-8'
# Same as activating the venv (dbt, dagster on PATH)
$env:PATH = (Join-Path $Root '.venv\Scripts') + ';' + $env:PATH
$Dagster = Join-Path $Root '.venv\Scripts\dagster.exe'

while ($true) {
    if (Start-Infrastructure) {
        $stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
        Write-Log "starting dagster dev (log: dagster-$stamp.log)"
        $proc = Start-Process -FilePath $Dagster `
            -ArgumentList @('dev', '-m', 'property_etl.definitions', '-h', '127.0.0.1', '-p', '3000') `
            -WorkingDirectory $Root -WindowStyle Hidden -PassThru `
            -RedirectStandardOutput (Join-Path $LogDir "dagster-$stamp.log") `
            -RedirectStandardError (Join-Path $LogDir "dagster-$stamp.err.log")
        $proc.WaitForExit()
        Write-Log "dagster dev exited with code $($proc.ExitCode) - restarting in 60 s"
    }
    Start-Sleep -Seconds 60
}
