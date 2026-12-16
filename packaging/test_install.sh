#!/bin/sh
# Install test for a .deb or .rpm (#655), in a clean container on this machine's architecture:
#
#   packaging/test_install.sh debian:12 dist/awanfs_0.1.0_amd64.deb [UPGRADE.deb]
#   packaging/test_install.sh fedora:40 dist/awanfs-0.1.0.x86_64.rpm [UPGRADE.rpm]
#
# UPGRADE is a later package release whose shipped config differs (build.sh with PKG_RELEASE=2):
# after it is installed over the first, the edited config and the object must still be there.
# (Installing the same package over itself cannot tell `noreplace` from a plain config file:
# dpkg and rpm keep an edited config whenever the shipped one did not change.)
#
# It installs the package, then checks:
# - the awanfs user, /usr/bin/awanfs and the packaged config are there;
# - the server starts as the awanfs user with the unit's ExecStart (systemd does not run in the
#   container);
# - a PUT and a GET with the config's user alice work;
# - after the config is edited and the same package is installed over itself (the upgrade path),
#   the edited config and the object are still there.
set -eu
image=$1
pkg=$2
here=$(cd "$(dirname "$0")" && pwd)
name="awanfs-pkg-test-$$"
port=9000
upgrade=${3:-}
file=$(basename "$pkg")
pkgdir=$(mktemp -d)
cp "$pkg" "$pkgdir/"
[ -z "$upgrade" ] || cp "$upgrade" "$pkgdir/"
up_file=$(basename "${upgrade:-none}")

cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$pkgdir"; }
trap cleanup EXIT INT TERM

docker run -d --init --name "$name" --network host -v "$pkgdir:/pkgs:ro" "$image" sleep 3600 >/dev/null
ctr() { docker exec "$name" sh -c "$1"; }

case "$file" in
    *.deb)
        install_cmd="apt-get update -q >/dev/null && DEBIAN_FRONTEND=noninteractive apt-get install -y -q /pkgs/$file"
        reinstall_cmd="DEBIAN_FRONTEND=noninteractive apt-get install -y -q --reinstall -o Dpkg::Options::=--force-confold /pkgs/$file"
        upgrade_cmd="DEBIAN_FRONTEND=noninteractive apt-get install -y -q -o Dpkg::Options::=--force-confold /pkgs/$up_file"
        ;;
    *.rpm)
        install_cmd="dnf install -y -q /pkgs/$file"
        reinstall_cmd="dnf reinstall -y -q /pkgs/$file"
        upgrade_cmd="dnf upgrade -y -q /pkgs/$up_file"
        ;;
    *) echo "test_install.sh: a .deb or an .rpm" >&2; exit 1 ;;
esac

echo "== install $file in $image"
ctr "$install_cmd"
ctr "command -v setpriv >/dev/null || { command -v dnf >/dev/null && dnf install -y -q util-linux; }"
ctr "id awanfs && ls -ld /var/lib/awanfs /etc/awanfs/awanfs.toml && /usr/bin/awanfs --version"
ctr "stat -c '%U %a %n' /var/lib/awanfs /etc/awanfs/awanfs.toml" | tee /dev/stderr | grep -q '^awanfs 600 /etc/awanfs/awanfs.toml$'
# F46: packaged config must not ship uncommented default users or secrets.
if ctr "grep -Eq '^[[:space:]]*(\[\[users\]\]|secret_key[[:space:]]*=)' /etc/awanfs/awanfs.toml"; then
    echo "packaged /etc/awanfs/awanfs.toml contains live default credentials" >&2
    exit 1
fi
ctr "cat >>/etc/awanfs/awanfs.toml <<'EOF'

[[users]]
name = \"pkgtest\"
account = \"team-a\"
access_key = \"AKPKGTESTINSTALL0001\"
secret_key = \"pkgtest-install-secret-value-000000000001\"
policy = '{\"Statement\": [{\"Effect\": \"Allow\", \"Action\": \"s3:*\", \"Resource\": [\"arn:aws:s3:::team-a-data\", \"arn:aws:s3:::team-a-data/*\"]}]}'
EOF
chown awanfs:awanfs /etc/awanfs/awanfs.toml && chmod 600 /etc/awanfs/awanfs.toml"

exec_start=$(ctr "sed -n 's/^ExecStart=//p' /usr/lib/systemd/system/awanfs.service")
echo "ExecStart from the installed unit: $exec_start"

start() {
    ctr "AWANFS_LOG=off setpriv --reuid=awanfs --regid=awanfs --clear-groups $exec_start >/tmp/awanfs.log 2>&1 & echo \$! >/tmp/awanfs.pid"
    i=0
    until curl -sf "http://127.0.0.1:$port/_awanfs/health/ready" >/dev/null; do
        i=$((i + 1))
        if [ "$i" -gt 100 ]; then ctr "cat /tmp/awanfs.log"; echo "the server did not start"; exit 1; fi
        sleep 0.2
    done
}
stop() {
    ctr "p=\$(cat /tmp/awanfs.pid); kill \$p; while kill -0 \$p 2>/dev/null; do sleep 0.2; done"
}

s3() { # s3 METHOD PATH [BODY_FILE]: prints the status, writes the body to /tmp/s3.out
    python3 - "$@" <<'PY'
import os, sys
sys.path.insert(0, os.environ["HERE"] + "/../scripts")
import smoke_release_bin as s
s.ACCESS_KEY, s.SECRET_KEY = "AKPKGTESTINSTALL0001", "pkgtest-install-secret-value-000000000001"
method, path = sys.argv[1], sys.argv[2]
body = open(sys.argv[3], "rb").read() if len(sys.argv) > 3 else b""
status, out = s.s3(method, 9000, path, body)
open("/tmp/s3.out", "wb").write(out)
print(status)
PY
}
export HERE="$here"

echo "== start as awanfs, PUT and GET"
start
head -c 300000 /dev/urandom >/tmp/object.bin
[ "$(s3 PUT /team-a-data)" = 200 ] || { cat /tmp/s3.out; exit 1; }
[ "$(s3 PUT /team-a-data/packaged.bin /tmp/object.bin)" = 200 ] || { cat /tmp/s3.out; exit 1; }
[ "$(s3 GET /team-a-data/packaged.bin)" = 200 ] && cmp /tmp/object.bin /tmp/s3.out
echo "PUT and GET OK"
stop

echo "== edit the config, install the package over itself"
ctr "printf '\n# edited by test_install.sh\n' >>/etc/awanfs/awanfs.toml"
ctr "$reinstall_cmd"
ctr "grep -q '^# edited by test_install.sh$' /etc/awanfs/awanfs.toml" || { echo "the edited config was replaced"; exit 1; }
echo "edited config kept"
start
[ "$(s3 GET /team-a-data/packaged.bin)" = 200 ] && cmp /tmp/object.bin /tmp/s3.out
echo "object kept after the reinstall: OK"
stop

if [ -n "$upgrade" ]; then
    echo "== upgrade to $up_file, whose shipped config differs"
    ctr "$upgrade_cmd"
    ctr "grep -q '^# edited by test_install.sh$' /etc/awanfs/awanfs.toml" || { echo "the upgrade replaced the edited config"; exit 1; }
    ctr "ls /etc/awanfs/"
    echo "edited config kept across the upgrade"
    start
    [ "$(s3 GET /team-a-data/packaged.bin)" = 200 ] && cmp /tmp/object.bin /tmp/s3.out
    echo "object kept after the upgrade: OK"
    stop
fi
echo "install test passed: $file in $image"
