#!/bin/sh
set -eu

chown root:root /usr/local/bin/agentos-cmd
chmod 0755 /usr/local/bin/agentos-cmd
selfcheck=$(mktemp -d)
trap 'rm -rf "$selfcheck"' EXIT
/usr/local/bin/agentos-cmd --root "$selfcheck/cmd" list | grep -q '"ok": true'
