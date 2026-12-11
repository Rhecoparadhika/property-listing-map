param(
    [Parameter(Mandatory = $true)]
    [int]$CrawlerPid
)

$ErrorActionPreference = "Stop"
$projectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$logPath = Join-Path $projectRoot "logs\scrapling_csv_export.log"
$pythonPath = Join-Path $projectRoot ".venv\Scripts\python.exe"

# Wait for this crawl command (not its optional Scrapling child process) to exit.
while ($true) {
    $crawler = Get-CimInstance Win32_Process -Filter "ProcessId = $CrawlerPid" -ErrorAction SilentlyContinue
    if (-not $crawler -or $crawler.CommandLine -notlike "*scripts.crawl_scrapling*") {
        break
    }
    Start-Sleep -Seconds 30
}

Set-Location $projectRoot
& $pythonPath -m scripts.export_csv bronze.raw_listings --out (Join-Path $projectRoot "exports\scrapling") *> $logPath
if ($LASTEXITCODE -ne 0) {
    throw "CSV export failed with exit code $LASTEXITCODE. See $logPath"
}
