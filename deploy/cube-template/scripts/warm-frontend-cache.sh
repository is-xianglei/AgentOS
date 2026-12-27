#!/bin/sh
set -eu

project=$(mktemp -d)
trap 'rm -rf "$project"' EXIT
cp -R /tmp/build-project "$project/application"
cd "$project/application"
deno install --frozen
