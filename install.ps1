# Install AwanFS on Windows (#668), PowerShell 5.1 or 7:
#
#   irm https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.ps1 | iex
#
# Downloads awanfs-x86_64-pc-windows-msvc.exe and its .sha256, checks the checksum (a mismatch
# installs nothing), installs it into %LOCALAPPDATA%\Programs\awanfs (added to the user PATH), and
# prints the command that starts it. Nothing runs with elevated rights.
#
# Settings, as environment variables (so they also work through `irm | iex`):
#   AWANFS_VERSION            vX.Y.Z to install that release (default: the latest)
#   AWANFS_INSTALL_DIR        where to install (default: %LOCALAPPDATA%\Programs\awanfs)
#   AWANFS_INSTALL_FORCE=1    replace an installed awanfs that is newer than the download
#   AWANFS_INSTALL_BASE_URL   replaces https://github.com/iskandarnorazli/Awanfs/releases
#                             (assets at BASE/latest/download/NAME or BASE/download/vX.Y.Z/NAME)
# A Windows service is not set up yet: it waits for the service mode of #664.

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version 2

function Get-AwanfsVersion([string]$Exe) {
    $line = & $Exe --version 2>$null | Select-Object -First 1
    if ($line -match '^awanfs (\d+\.\d+\.\d+)') { return [version]$Matches[1] }
    return $null
}

function Install-AwanfsBinary {
    if (-not [Environment]::Is64BitOperatingSystem) { throw 'install.ps1: only 64-bit Windows has a release binary' }
    $arch = $env:PROCESSOR_ARCHITECTURE
    if ($arch -ne 'AMD64') { throw "install.ps1: no release binary for $arch Windows; build from source (docs/quickstart.md)" }
    $asset = 'awanfs-x86_64-pc-windows-msvc.exe'

    $base = if ($env:AWANFS_INSTALL_BASE_URL) { $env:AWANFS_INSTALL_BASE_URL } else { 'https://github.com/iskandarnorazli/Awanfs/releases' }
    $tag = $env:AWANFS_VERSION
    if ($tag) {
        if ($tag -notmatch '^v\d+\.\d+\.\d+([+-][0-9A-Za-z.-]+)?$') { throw "install.ps1: AWANFS_VERSION takes vX.Y.Z, not $tag" }
        $url = "$base/download/$tag/$asset"
    } else {
        $url = "$base/latest/download/$asset"
    }

    $tmp = Join-Path ([IO.Path]::GetTempPath()) ("awanfs-install-" + [Guid]::NewGuid())
    New-Item -ItemType Directory -Path $tmp | Out-Null
    try {
        $exe = Join-Path $tmp $asset
        Write-Output "downloading $url"
        [Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
        Invoke-WebRequest -UseBasicParsing -Uri $url -OutFile $exe
        Invoke-WebRequest -UseBasicParsing -Uri "$url.sha256" -OutFile "$exe.sha256"
        $want = ((Get-Content -Raw "$exe.sha256").Trim() -split '\s+')[0].ToLowerInvariant()
        $got = (Get-FileHash -Algorithm SHA256 $exe).Hash.ToLowerInvariant()
        if ($got -ne $want) { throw "install.ps1: checksum mismatch for ${asset}: sha256 $got, the release says $want. Nothing was installed." }
        Write-Output "checksum OK: $got"
        $newVersion = Get-AwanfsVersion $exe
        if (-not $newVersion) { throw 'install.ps1: the downloaded binary does not run here (awanfs --version printed nothing)' }

        $dir = if ($env:AWANFS_INSTALL_DIR) { $env:AWANFS_INSTALL_DIR } else { Join-Path $env:LOCALAPPDATA 'Programs\awanfs' }
        $dest = Join-Path $dir 'awanfs.exe'
        if ((Test-Path $dest) -and $env:AWANFS_INSTALL_FORCE -ne '1') {
            $oldVersion = Get-AwanfsVersion $dest
            if ($oldVersion -and $oldVersion -gt $newVersion) {
                throw "install.ps1: $dest is $oldVersion, newer than $newVersion; set AWANFS_INSTALL_FORCE=1 to replace it"
            }
        }
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
        Copy-Item -Force $exe $dest
        Write-Output "installed $(& $dest --version) at $dest"

        $userPath = [Environment]::GetEnvironmentVariable('Path', 'User')
        if (-not $userPath) { $userPath = '' }
        if (($userPath -split ';') -notcontains $dir) {
            [Environment]::SetEnvironmentVariable('Path', (($userPath.TrimEnd(';') + ";$dir").TrimStart(';')), 'User')
            Write-Output "added $dir to your user PATH (open a new terminal to use it)"
        }
        Write-Output ''
        Write-Output 'Start it:'
        Write-Output "  `$env:AWANFS_ACCESS_KEY='mykey'; `$env:AWANFS_SECRET_KEY='change-me-to-a-long-secret'; awanfs --port 9000 --data-dir .\awanfs-data"
    } finally {
        Remove-Item -Recurse -Force $tmp -ErrorAction SilentlyContinue
    }
}

Install-AwanfsBinary
