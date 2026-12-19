#!/bin/sh
set -eu

project=$(mktemp -d)
trap 'rm -rf "$project"' EXIT
agentos-frontend-init "$project/application"
cd "$project/application"
deno install --cached-only --frozen
deno task check
deno task build
test -s dist/index.html
