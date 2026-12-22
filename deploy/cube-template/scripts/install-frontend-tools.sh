#!/bin/sh
set -eu

: "${NPM_REGISTRY:?NPM_REGISTRY 未设置}"
: "${PNPM_VERSION:?PNPM_VERSION 未设置}"

ln -sf /opt/agentos/frontend/bin/node /usr/local/bin/node
ln -s ../lib/node_modules/npm/bin/npm-cli.js /opt/agentos/frontend/bin/npm
ln -s ../lib/node_modules/npm/bin/npx-cli.js /opt/agentos/frontend/bin/npx
printf '%s\n' "$NPM_REGISTRY" > /opt/agentos/frontend/npm-registry
for tool in deno npm npx pnpm; do
    ln -sf /opt/agentos/frontend/frontend-command "/usr/local/bin/$tool"
done

npm install --global --prefix /opt/agentos/frontend --cache /tmp/agentos-npm-cache \
    --ignore-scripts --no-audit --no-fund "pnpm@${PNPM_VERSION}"
rm -rf /tmp/agentos-npm-cache

node --version
deno --version
pnpm --version
