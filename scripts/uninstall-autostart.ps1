# Removes the codebuddy-bridge logon scheduled task.
# Run with pwsh: pwsh -File scripts\uninstall-autostart.ps1
$ErrorActionPreference = 'Stop'

$taskName = 'codebuddy-bridge'
if (Get-ScheduledTask -TaskName $taskName -ErrorAction SilentlyContinue) {
    Unregister-ScheduledTask -TaskName $taskName -Confirm:$false
    Write-Host "Scheduled task '$taskName' removed."
} else {
    Write-Host "Scheduled task '$taskName' is not installed."
}
