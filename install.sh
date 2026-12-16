#!/bin/sh
# Install AwanFS on Linux or macOS (#668):
#
#   curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/iskandarnorazli/Awanfs/main/install.sh | sh -s -- --version v0.1.0 --systemd
#
# Downloads the release binary for this machine and its .sha256, checks the checksum (a mismatch
# installs nothing), installs it, and prints the command that starts it.
#
# Options:
#   --version vX.Y.Z   that release (default: the latest)
#   --prefix DIR       install into DIR/bin (default: /usr/local when run as root, else ~/.local)
#   --gnu              on Linux, the glibc build (default: the static musl build)
#   --force            replace an installed awanfs that is newer than the download
#   --systemd          Linux, as root: install the systemd unit, the awanfs user, /var/lib/awanfs
#                      and /etc/awanfs/awanfs.env with generated keys (not started)
#   --print-target     print the release asset this machine gets, and exit
#
# Environment: AWANFS_INSTALL_BASE_URL replaces https://github.com/iskandarnorazli/Awanfs/releases
# (assets at BASE/latest/download/NAME or BASE/download/vX.Y.Z/NAME); AWANFS_INSTALL_RAW_URL replaces
# https://raw.githubusercontent.com/iskandarnorazli/Awanfs (for the systemd unit).
set -eu

REPO_RELEASES="https://github.com/iskandarnorazli/Awanfs/releases"
REPO_RAW="https://raw.githubusercontent.com/iskandarnorazli/Awanfs"

die() {
    printf 'install.sh: %s\n' "$*" >&2
    exit 1
}

say() {
    printf '%s\n' "$*"
}

version=""
prefix=""
libc="musl"
force=0
systemd=0
print_target=0
while [ $# -gt 0 ]; do
    case "$1" in
        --version) [ $# -ge 2 ] || die "--version needs a value such as v0.1.0"; version="$2"; shift 2 ;;
        --prefix) [ $# -ge 2 ] || die "--prefix needs a directory"; prefix="$2"; shift 2 ;;
        --gnu) libc="gnu"; shift ;;
        --force) force=1; shift ;;
        --systemd) systemd=1; shift ;;
        --print-target) print_target=1; shift ;;
        -h | --help) sed -n '2,24p' "$0" 2>/dev/null || true; exit 0 ;;
        *) die "unknown option $1" ;;
    esac
done
if [ -n "$version" ]; then
    printf '%s\n' "$version" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+([+-][0-9A-Za-z.-]+)?$' \
        || die "--version takes vX.Y.Z, not $version"
fi

# The release asset for this machine.
os=$(uname -s)
arch=$(uname -m)
case "$arch" in
    x86_64 | amd64) arch="x86_64" ;;
    aarch64 | arm64) arch="aarch64" ;;
    *) die "no release binary for the $arch architecture; build from source (docs/quickstart.md)" ;;
esac
case "$os" in
    Linux) target="$arch-unknown-linux-$libc" ;;
    Darwin)
        [ "$arch" = "aarch64" ] || die "the macOS release is for Apple silicon only; build from source on Intel Macs"
        target="aarch64-apple-darwin"
        ;;
    *) die "no release binary for $os; on Windows use install.ps1" ;;
esac
asset="awanfs-$target"
if [ "$print_target" = 1 ]; then
    say "$asset"
    exit 0
fi

base="${AWANFS_INSTALL_BASE_URL:-$REPO_RELEASES}"
if [ -n "$version" ]; then
    url="$base/download/$version/$asset"
else
    url="$base/latest/download/$asset"
fi

fetch() { # fetch URL FILE
    case "$1" in
        https://*)
            if command -v curl >/dev/null 2>&1; then
                curl -fsSL --proto '=https' --tlsv1.2 --retry 3 -o "$2" "$1"
            elif command -v wget >/dev/null 2>&1; then
                wget -q --https-only --secure-protocol=TLSv1_2 -O "$2" "$1"
            else
                die "neither curl nor wget is installed"
            fi
            ;;
        http://127.0.0.1:* | http://localhost:*)
            if command -v curl >/dev/null 2>&1; then
                curl -fsSL --retry 3 -o "$2" "$1"
            elif command -v wget >/dev/null 2>&1; then
                wget -q -O "$2" "$1"
            else
                die "neither curl nor wget is installed"
            fi
            ;;
        *)
            die "refusing insecure download URL $1 (must be https://)"
            ;;
    esac
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | cut -d ' ' -f 1
    else
        die "neither sha256sum nor shasum is installed"
    fi
}

# The version in an `awanfs --version` line: awanfs 0.1.0 (...).
version_of() {
    "$1" --version 2>/dev/null | sed -n 's/^awanfs \([0-9][0-9.]*\).*/\1/p' | head -n 1
}

# newer A B: true when version A is newer than version B.
newer() {
    awk -v a="$1" -v b="$2" 'BEGIN {
        n = split(a, x, "."); m = split(b, y, ".");
        for (i = 1; i <= 3; i++) { if (x[i] + 0 > y[i] + 0) exit 0; if (x[i] + 0 < y[i] + 0) exit 1 }
        exit 1 }'
}

tmp=$(mktemp -d 2>/dev/null || mktemp -d -t awanfs)
trap 'rm -rf "$tmp"' EXIT INT TERM

say "downloading $url"
fetch "$url" "$tmp/$asset" || die "could not download $url"
fetch "$url.sha256" "$tmp/$asset.sha256" || die "could not download $url.sha256"
want=$(cut -d ' ' -f 1 <"$tmp/$asset.sha256" | tr 'A-F' 'a-f')
got=$(sha256_of "$tmp/$asset")
if [ "$got" != "$want" ]; then
    die "checksum mismatch for $asset: sha256 $got, the release says $want. Nothing was installed."
fi
say "checksum OK: $got"
chmod +x "$tmp/$asset"
new_version=$(version_of "$tmp/$asset")
[ -n "$new_version" ] || die "the downloaded binary does not run on this machine (awanfs --version printed nothing)"

if [ -z "$prefix" ]; then
    if [ "$(id -u)" = 0 ]; then prefix="/usr/local"; else prefix="$HOME/.local"; fi
fi
dest="$prefix/bin/awanfs"
if [ -x "$dest" ] && [ "$force" = 0 ]; then
    old_version=$(version_of "$dest")
    if [ -n "$old_version" ] && newer "$old_version" "$new_version"; then
        die "$dest is $old_version, newer than $new_version; pass --force to replace it"
    fi
fi
mkdir -p "$prefix/bin"
cp "$tmp/$asset" "$dest.tmp"
mv -f "$dest.tmp" "$dest"
say "installed $("$dest" --version) at $dest"

if [ "$systemd" = 1 ]; then
    [ "$os" = Linux ] || die "--systemd is for Linux"
    [ "$(id -u)" = 0 ] || die "--systemd needs root: run it with sudo"
    command -v systemctl >/dev/null 2>&1 || die "systemctl not found"
    ref="${version:-main}"
    raw="${AWANFS_INSTALL_RAW_URL:-$REPO_RAW}"
    fetch "$raw/$ref/deploy/systemd/awanfs.service" "$tmp/awanfs.service" || die "could not download the systemd unit"
    # Escape sed replacement metacharacters (&, \, #) in $dest (F64).
    escaped_dest=$(printf '%s' "$dest" | sed 's/[&#\\]/\\&/g')
    sed "s#/usr/local/bin/awanfs#$escaped_dest#" "$tmp/awanfs.service" >/etc/systemd/system/awanfs.service
    id awanfs >/dev/null 2>&1 || useradd --system --home-dir /var/lib/awanfs --shell /usr/sbin/nologin awanfs
    install -d -m 0700 -o awanfs -g awanfs /var/lib/awanfs
    install -d -m 0750 -o root -g awanfs /etc/awanfs
    if [ ! -f /etc/awanfs/awanfs.env ]; then
        key=$(od -An -N 10 -tx1 /dev/urandom | tr -d ' \n')
        secret=$(od -An -N 32 -tx1 /dev/urandom | tr -d ' \n')
        umask 077
        printf 'AWANFS_ACCESS_KEY=AK%s\nAWANFS_SECRET_KEY=%s\n' "$key" "$secret" >/etc/awanfs/awanfs.env
        say "wrote /etc/awanfs/awanfs.env (mode 600) with a new access key and secret"
    fi
    systemctl daemon-reload
    say "systemd unit installed. Start it with: systemctl enable --now awanfs"
    exit 0
fi

case ":$PATH:" in
    *":$prefix/bin:"*) run="awanfs" ;;
    *) run="$dest"; say "note: $prefix/bin is not on your PATH" ;;
esac
say ""
say "Start it:"
say "  AWANFS_ACCESS_KEY=mykey AWANFS_SECRET_KEY=change-me-to-a-long-secret $run --port 9000 --data-dir ./awanfs-data"
