# Builds release binaries and packages them into dist/CodeBuddyBridge-Setup-<version>.exe.
# Requires NSIS (makensis): scoop install extras/nsis
# Usage: pwsh -File scripts\build-installer.ps1
$ErrorActionPreference = 'Stop'

$repoRoot = Split-Path -Parent $PSScriptRoot
$nsi = Join-Path $repoRoot 'installer\codebuddy-bridge.nsi'
$icon = Join-Path $repoRoot 'assets\codebuddy-bridge.ico'

if (-not (Test-Path -LiteralPath $icon)) {
    throw "Icon not found at $icon. Run 'python scripts\make-icon.py' first."
}

function Find-Makensis {
    $cmd = Get-Command makensis -ErrorAction SilentlyContinue
    if ($cmd) { return $cmd.Source }
    $candidates = @(
        (Join-Path $env:USERPROFILE 'scoop\shims\makensis.exe'),
        (Join-Path $env:USERPROFILE 'scoop\apps\nsis\current\makensis.exe'),
        (Join-Path ${env:ProgramFiles(x86)} 'NSIS\makensis.exe'),
        (Join-Path $env:ProgramFiles 'NSIS\makensis.exe')
    )
    if ($env:NSISDIR) { $candidates = @(Join-Path $env:NSISDIR 'makensis.exe') + $candidates }
    foreach ($candidate in $candidates) {
        if ($candidate -and (Test-Path -LiteralPath $candidate)) { return $candidate }
    }
    throw "makensis not found. Install NSIS first, e.g. 'scoop install extras/nsis'."
}

$versionMatch = Select-String -Path (Join-Path $repoRoot 'Cargo.toml') -Pattern '^version\s*=\s*"([^"]+)"' | Select-Object -First 1
if (-not $versionMatch) { throw 'Failed to read package version from Cargo.toml.' }
$version = $versionMatch.Matches[0].Groups[1].Value

$makensis = Find-Makensis

# Remap build-machine paths so panic location strings do not leak local usernames/paths.
$sep = [char]0x1f
$oldEncoded = $env:CARGO_ENCODED_RUSTFLAGS
$oldRustFlags = $env:RUSTFLAGS
$tokens = @()
if ($oldEncoded) {
    $tokens += $oldEncoded -split [regex]::Escape([string]$sep)
} elseif ($oldRustFlags) {
    $tokens += @($oldRustFlags -split '\s+' | Where-Object { $_ })
}
$remapPrefixes = @(
    @($repoRoot, '/src'),
    @($env:USERPROFILE, '/build'),
    @($env:CARGO_HOME, '/cargo'),
    @($env:RUSTUP_HOME, '/rustup')
)
foreach ($pair in $remapPrefixes) {
    if ($pair[0]) { $tokens += "--remap-path-prefix=$($pair[0])=$($pair[1])" }
}

Push-Location $repoRoot
$env:CARGO_ENCODED_RUSTFLAGS = $tokens -join $sep
$env:RUSTFLAGS = $null
try {
    cargo build --release --bins
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed with exit code $LASTEXITCODE" }

    New-Item -ItemType Directory -Force -Path (Join-Path $repoRoot 'dist') | Out-Null
    & $makensis '/INPUTCHARSET' 'UTF8' "/DAPP_VERSION=$version" $nsi
    if ($LASTEXITCODE -ne 0) { throw "makensis failed with exit code $LASTEXITCODE" }
} finally {
    Pop-Location
    $env:CARGO_ENCODED_RUSTFLAGS = $oldEncoded
    $env:RUSTFLAGS = $oldRustFlags
}

$outFile = Join-Path $repoRoot "dist\CodeBuddyBridge-Setup-$version.exe"
if (-not (Test-Path -LiteralPath $outFile)) { throw "Installer not found at $outFile" }
Write-Host "Installer built: $outFile"
