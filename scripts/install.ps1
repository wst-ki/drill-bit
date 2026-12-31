<#
.SYNOPSIS
Install the prebuilt Rust `drill.exe` CLI binary from wst-ki/drill-bit GitHub Releases with SHA-256 verification.

.EXAMPLE
irm https://raw.githubusercontent.com/wst-ki/drill-bit/main/scripts/install.ps1 | iex

.EXAMPLE
.\install.ps1 -Version v0.4.0 -AddToPath
#>
[CmdletBinding()]
param(
    [string]$Version = "latest",
    [string]$Dir = (Join-Path $env:LOCALAPPDATA "drill-bit\bin"),
    [string]$Mirror = "",
    [string]$FromDir = "",
    [switch]$AddToPath
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$ProgressPreference = "SilentlyContinue"

$Repo = "wst-ki/drill-bit"
$Target = "x86_64-pc-windows-msvc"

if ([Environment]::Is64BitOperatingSystem -eq $false) {
    throw "Unsupported Windows architecture (64-bit x86_64 required). Use Python CLI: python scripts/drill.py --help"
}

if ($FromDir -and ($Version -eq "latest" -or $Mirror)) {
    throw "Use -FromDir with an explicit -Version and without -Mirror."
}
if ($Version -eq "latest") {
    $ApiUrl = "https://api.github.com/repos/$Repo/releases/latest"
    $Release = Invoke-RestMethod -Uri $ApiUrl -Headers @{ "User-Agent" = "drill-bit-installer" }
    $Tag = $Release.tag_name
    if ([string]::IsNullOrWhiteSpace($Tag)) {
        throw "Failed to resolve latest release tag from GitHub API; pass -Version explicitly."
    }
} else {
    $Tag = $Version
}

if ($Tag -notmatch '^[a-zA-Z0-9._-]+$') {
    throw "Invalid release tag."
}
$Archive = "drill-$Tag-$Target.zip"
if ([string]::IsNullOrWhiteSpace($Mirror)) {
    $DlRoot = "https://github.com/$Repo/releases/download/$Tag"
} else {
    $DlRoot = $Mirror.TrimEnd("/")
}

$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("drill-install-" + [Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $TmpDir -Force | Out-Null

try {
    $ArchivePath = Join-Path $TmpDir $Archive
    $SumsPath = Join-Path $TmpDir "SHA256SUMS.txt"
    $ExtractDir = Join-Path $TmpDir "extract"

    Write-Host "Downloading $Archive ($Tag)..."
    if ($FromDir) {
        Copy-Item -LiteralPath (Join-Path $FromDir $Archive) -Destination $ArchivePath
        Copy-Item -LiteralPath (Join-Path $FromDir "SHA256SUMS.txt") -Destination $SumsPath
    } else {
        Invoke-WebRequest -Uri "$DlRoot/$Archive" -OutFile $ArchivePath -UseBasicParsing
        Invoke-WebRequest -Uri "$DlRoot/SHA256SUMS.txt" -OutFile $SumsPath -UseBasicParsing
    }

    $ExpectedSha = $null
    foreach ($Line in Get-Content -Path $SumsPath -Encoding UTF8) {
        if ($Line -match '^\s*([0-9a-fA-F]{64})\s+\*?\.?/?(.+?)\s*$') {
            if ($Matches[2] -eq $Archive) {
                $ExpectedSha = $Matches[1].ToLowerInvariant()
                break
            }
        }
    }
    if (-not $ExpectedSha) {
        throw "Checksum entry for $Archive not found in SHA256SUMS.txt"
    }

    $ActualSha = (Get-FileHash -Path $ArchivePath -Algorithm SHA256).Hash.ToLowerInvariant()
    if ($ActualSha -ne $ExpectedSha) {
        throw "SHA-256 verification failed for $Archive! Expected: $ExpectedSha, Actual: $ActualSha"
    }

    Expand-Archive -Path $ArchivePath -DestinationPath $ExtractDir -Force
    $BinSrc = Join-Path $ExtractDir "drill.exe"
    if (-not (Test-Path $BinSrc -PathType Leaf)) {
        throw "Archive did not contain drill.exe"
    }

    New-Item -ItemType Directory -Path $Dir -Force | Out-Null
    $BinDest = Join-Path $Dir "drill.exe"
    Copy-Item -Path $BinSrc -Destination $BinDest -Force

    Write-Host "Installed: $BinDest"
    & $BinDest --version
    if ($LASTEXITCODE -ne 0) {
        throw "The installed drill.exe failed its version check."
    }

    if ($AddToPath) {
        $UserPath = [Environment]::GetEnvironmentVariable("Path", "User")
        $Entries = @()
        if ($UserPath) {
            $Entries = $UserPath -split ";" | Where-Object { $_ -ne "" }
        }
        if ($Entries -notcontains $Dir) {
            $NewPath = (@($Entries) + @($Dir)) -join ";"
            [Environment]::SetEnvironmentVariable("Path", $NewPath, "User")
            Write-Host "Added $Dir to User PATH (restart terminal to take effect)."
        }
    } elseif (($env:Path -split ";") -notcontains $Dir) {
        Write-Host "Note: add $Dir to PATH or re-run with -AddToPath, e.g.:"
        Write-Host "  `$env:Path = `"$Dir;`$env:Path`""
    }
} finally {
    if (Test-Path $TmpDir) {
        Remove-Item -Path $TmpDir -Recurse -Force -ErrorAction SilentlyContinue
    }
}
