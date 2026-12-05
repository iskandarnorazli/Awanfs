#!/bin/sh
# Build the .deb and the .rpm for one architecture (#655):
#   packaging/build.sh BINARY amd64|arm64 OUTDIR [VERSION]
# The version is what `BINARY --version` prints (#649), or VERSION when the binary cannot run
# here (another architecture). Needs nfpm on PATH.
set -eu
bin=$1
arch=$2
out=$3
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
version=${4:-$("$bin" --version | sed -n 's/^awanfs \([0-9][0-9.]*\).*/\1/p')}
[ -n "$version" ] || { echo "build.sh: $bin --version printed no version" >&2; exit 1; }
mkdir -p "$out"
unit="$out/awanfs.service"
# The unit of deploy/systemd with the package's paths: the binary in /usr/bin, the packaged
# config, and the keys file optional (the config holds the users).
sed -e 's#^ExecStart=/usr/local/bin/awanfs \(.*\)$#ExecStart=/usr/bin/awanfs \1 --config /etc/awanfs/awanfs.toml#' \
    -e 's#^EnvironmentFile=/etc/awanfs/awanfs.env#EnvironmentFile=-/etc/awanfs/awanfs.env#' \
    "$here/../deploy/systemd/awanfs.service" >"$unit"
grep -q '^ExecStart=/usr/bin/awanfs .* --config /etc/awanfs/awanfs.toml$' "$unit" || { echo "build.sh: the unit's ExecStart did not change" >&2; exit 1; }
case "$arch" in
    amd64) rpm_arch=x86_64 ;;
    arm64) rpm_arch=aarch64 ;;
    *) echo "build.sh: arch is amd64 or arm64" >&2; exit 1 ;;
esac
out_abs=$(cd "$out" && pwd)
bin_abs=$(cd "$(dirname "$bin")" && pwd)/$(basename "$bin")
# nFPM does not expand variables in `src`, so the config is filled in here.
cfg="$out_abs/nfpm.yaml"
sed -e "s#\${PKG_ARCH}#$arch#g" -e "s#\${PKG_VERSION}#$version#g" \
    -e "s#\${PKG_BIN}#$bin_abs#g" -e "s#\${PKG_UNIT}#$out_abs/awanfs.service#g" \
    -e "s#src: ../deploy/#src: $root/deploy/#" -e "s#: scripts/#: $here/scripts/#" \
    "$here/nfpm.yaml" >"$cfg"
nfpm package --config "$cfg" --packager deb --target "$out_abs/awanfs_${version}_${arch}.deb"
nfpm package --config "$cfg" --packager rpm --target "$out_abs/awanfs-${version}.${rpm_arch}.rpm"
rm -f "$cfg"
rm -f "$unit"
cd "$out_abs"
for f in "awanfs_${version}_${arch}.deb" "awanfs-${version}.${rpm_arch}.rpm"; do
    sha256sum "$f" >"$f.sha256"
done
ls -l "$out_abs"
