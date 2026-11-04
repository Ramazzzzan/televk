# Builds a self-contained offline ZIP from this release's extracted source and
# the user's existing TeleVK Git checkout (the eight unchanged vetted wheels).
param(
    [Parameter(Mandatory=$true)][string]$SourceDir,
    [Parameter(Mandatory=$true)][string]$ExistingCheckout,
    [Parameter(Mandatory=$true)][string]$OutputZip
)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
$source = (Resolve-Path -LiteralPath $SourceDir).Path
$existing = (Resolve-Path -LiteralPath $ExistingCheckout).Path
$output = [System.IO.Path]::GetFullPath($OutputZip)
if (Test-Path -LiteralPath (Join-Path $source '.git')) {
    throw 'SourceDir must be a clean, separate extraction of the release ZIP, not a Git checkout.'
}
foreach ($name in @('config.json', '.env', 'secrets', 'state')) {
    if (Test-Path -LiteralPath (Join-Path $source $name)) {
        throw "Release source contains private/runtime path $name; refusing to package."
    }
}
if (-not (Select-String -Quiet -SimpleMatch '__version__ = "0.1.4"' -Path (Join-Path $source 'televk\__init__.py'))) {
    throw 'SourceDir does not contain TeleVK 0.1.4.'
}
$wheels = @(Get-ChildItem -LiteralPath (Join-Path $existing 'wheelhouse') -Filter '*.whl' -File)
if ($wheels.Count -ne 8) { throw "Expected 8 pinned wheel files in existing checkout, found $($wheels.Count)." }
$dest = Join-Path $source 'wheelhouse'
foreach ($wheel in $wheels) {
    Copy-Item -LiteralPath $wheel.FullName -Destination $dest -Force
}
$manifest = Join-Path $dest 'EXPECTED_SHA256SUMS'
$rows = @(Get-Content -LiteralPath $manifest | Where-Object { $_.Trim() })
if ($rows.Count -ne 8) { throw 'Expected manifest with exactly 8 wheel hashes.' }
foreach ($row in $rows) {
    if ($row -notmatch '^([0-9a-f]{64})\s{2}(.+\.whl)$') { throw "Invalid manifest entry: $row" }
    $expected, $file = $Matches[1], $Matches[2]
    $path = Join-Path $dest $file
    if (-not (Test-Path -LiteralPath $path)) { throw "Missing wheel: $file" }
    $actual = (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($actual -ne $expected) { throw "Wheel checksum mismatch: $file" }
}
Copy-Item -LiteralPath $manifest -Destination (Join-Path $dest 'SHA256SUMS') -Force
if (Test-Path -LiteralPath $output) { throw "OutputZip exists: $output" }
[System.IO.Compression.ZipFile]::CreateFromDirectory(
    $source, $output, [System.IO.Compression.CompressionLevel]::Optimal, $false
)
Write-Host "Verified and created complete offline bundle: $output"
