#!/bin/sh
# After install or upgrade (#655): the awanfs system user owns its data and its config. Nothing
# is started; on upgrade a running service is restarted.
set -e
if ! getent passwd awanfs >/dev/null 2>&1; then
    useradd --system --user-group --home-dir /var/lib/awanfs --no-create-home --shell /usr/sbin/nologin awanfs
fi
mkdir -p /var/lib/awanfs
chown awanfs:awanfs /var/lib/awanfs
chmod 0700 /var/lib/awanfs
chown awanfs:awanfs /etc/awanfs/awanfs.toml
chmod 0600 /etc/awanfs/awanfs.toml
if [ -d /run/systemd/system ]; then
    systemctl daemon-reload || true
    systemctl try-restart awanfs.service || true
fi
exit 0
