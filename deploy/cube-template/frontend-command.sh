#!/bin/sh
set -eu

if [ -z "${NPM_CONFIG_REGISTRY:-}" ]; then
    IFS= read -r NPM_CONFIG_REGISTRY < /opt/agentos/frontend/npm-registry
    export NPM_CONFIG_REGISTRY
fi

command_name="${0##*/}"
if [ "$command_name" = deno ]; then
    export DENO_DIR="${DENO_DIR:-/var/cache/agentos/deno}"
fi

exec "/opt/agentos/frontend/bin/$command_name" "$@"
