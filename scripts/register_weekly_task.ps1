# Registers (or updates) the Windows scheduled task that keeps Dagster running, so the
# weekly schedule `weekly_full_medallion_pipeline` fires. Run once, as the normal user:
#
#   powershell -ExecutionPolicy Bypass -File scripts\register_weekly_task.ps1
#
# Remove it again with:
#   Unregister-ScheduledTask -TaskName 'PropertyETL Dagster' -Confirm:$false

$Root = Split-Path -Parent $PSScriptRoot
$TaskName = 'PropertyETL Dagster'
$Script = Join-Path $Root 'scripts\start_dagster.ps1'

$action = New-ScheduledTaskAction -Execute 'powershell.exe' `
    -Argument "-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$Script`"" `
    -WorkingDirectory $Root
# Start at logon (Docker Desktop also needs the user session)
$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet `
    -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable `
    -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) `
    -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 5)
$principal = New-ScheduledTaskPrincipal -UserId "$env:USERDOMAIN\$env:USERNAME" -LogonType Interactive -RunLevel Limited

Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings `
    -Principal $principal -Description 'Keeps Dagster (UI + daemon) running for the weekly property ETL pipeline.' `
    -Force | Out-Null
Write-Output "Registered scheduled task '$TaskName' (runs at logon): $Script"
