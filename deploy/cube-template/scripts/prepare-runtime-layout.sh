#!/bin/sh
set -eu

mkdir -p /workspace /var/lib/agentos/cmd /opt/agentos/skills
chown "agent:$(id -g agent)" /workspace
chown root:root /var/lib/agentos/cmd /opt/agentos/skills
chmod 0755 /workspace /var/lib/agentos/cmd /opt/agentos/skills
ln -s agentos-application-prepare /usr/local/bin/agentos-application-pack
install -d -o agent -g "$(id -gn agent)" /var/cache/agentos/deno
