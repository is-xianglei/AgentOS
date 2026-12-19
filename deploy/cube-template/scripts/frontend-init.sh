#!/bin/sh
set -eu

if [ "$#" -gt 1 ]; then
    echo '用法：agentos-frontend-init [应用目录]' >&2
    exit 2
fi

application_dir="${1:-/workspace/application}"
if ! mkdir -- "$application_dir"; then
    echo '请选择一个可以创建的新应用目录。' >&2
    exit 1
fi

cp -R -- /opt/agentos/frontend-template/. "$application_dir/"
