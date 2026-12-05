#!/bin/sh
# Before removal (#655): stop the service. Data in /var/lib/awanfs and the config are kept,
# on remove and on purge.
set -e
case "${1:-}" in
    upgrade | 1) exit 0 ;; # deb upgrade, or rpm with the package still installed afterwards
esac
if [ -d /run/systemd/system ]; then
    systemctl stop awanfs.service || true
fi
exit 0
