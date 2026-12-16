#!/bin/sh
# Build the .deb and the .rpm for one architecture (#655):
#   packaging/build.sh BINARY amd64|arm64 OUTDIR [VERSION]
# The version is what `BINARY --version` prints (#649), or VERSION when the binary cannot run
# here (another architecture). Needs nfpm on PATH.
# PKG_RELEASE=N (default 1) sets the package release; a release above 1 also ships a config
# that differs from the source one by a comment line, so the install test can check that an
# upgrade keeps the operator's edited config (test_install.sh).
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
rel=${PKG_RELEASE:-1}
config_src="$out_abs/awanfs.toml"
# F46: Comment out example entries so packages never ship live default credentials
# in /etc/awanfs/awanfs.toml (fail closed until the operator configures real keys).
sed -e '/^[[:space:]]*$/b' -e '/^[[:space:]]*#/b' -e 's/^/# /' \
    "$root/deploy/awanfs.example.toml" >"$config_src"
if [ "$rel" != 1 ]; then
    printf '\n# Shipped with package release %s.\n' "$rel" >>"$config_src"
fi
if [ "$rel" = 1 ]; then deb_name="awanfs_${version}_${arch}.deb"; rpm_name="awanfs-${version}.${rpm_arch}.rpm"
else deb_name="awanfs_${version}-${rel}_${arch}.deb"; rpm_name="awanfs-${version}-${rel}.${rpm_arch}.rpm"; fi
# nFPM does not expand variables in `src`, so the config is filled in here.
cfg="$out_abs/nfpm.yaml"
sed -e "s#\${PKG_ARCH}#$arch#g" -e "s#\${PKG_VERSION}#$version#g" \
    -e "s#\${PKG_BIN}#$bin_abs#g" -e "s#\${PKG_UNIT}#$out_abs/awanfs.service#g" \
    -e "s#src: ../deploy/awanfs.example.toml#src: $config_src#" -e "s#^release: 1#release: $rel#" \
    -e "s#: scripts/#: $here/scripts/#" \
    "$here/nfpm.yaml" >"$cfg"
nfpm package --config "$cfg" --packager deb --target "$out_abs/$deb_name"
nfpm package --config "$cfg" --packager rpm --target "$out_abs/$rpm_name"
rm -f "$cfg" "$out_abs/awanfs.toml"
rm -f "$unit"
cd "$out_abs"
for f in "$deb_name" "$rpm_name"; do
    sha256sum "$f" >"$f.sha256"
done
ls -l "$out_abs"
