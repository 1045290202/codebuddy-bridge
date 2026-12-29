# Registers a logon scheduled task that starts codebuddy-bridge hidden.
# Run with pwsh: pwsh -File scripts\install-autostart.ps1
$ErrorActionPreference = 'Stop'

$taskName = 'codebuddy-bridge'
$repoRoot = Split-Path -Parent $PSScriptRoot
$launcher = Join-Path $repoRoot 'target\release\bridge-launcher.exe'
if (-not (Test-Path -LiteralPath $launcher)) {
    throw "bridge-launcher.exe not found at $launcher. Run 'cargo build --release' first."
}

$currentUser = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $launcher -WorkingDirectory (Split-Path -Parent $launcher)
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $currentUser
$trigger.Delay = 'PT20S'
$settings = New-ScheduledTaskSettingsSet `
    -Hidden `
    -AllowStartIfOnBatteries `
    -DontStopIfGoingOnBatteries `
    -StartWhenAvailable `
    -MultipleInstances IgnoreNew `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 2)

Register-ScheduledTask `
    -TaskName $taskName `
    -Action $action `
    -Trigger $trigger `
    -Settings $settings `
    -Description 'Start codebuddy-bridge OpenAI-compatible gateway at logon' `
    -Force | Out-Null

Write-Host "Scheduled task '$taskName' installed for $currentUser (logon + 20s)."
