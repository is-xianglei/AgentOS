#!/bin/sh
set -eu

source_dir=${1:?请传入模板构建资源目录}

install -d /opt/agentos/frontend /opt/agentos/application-runtime-sdk
install -m 0755 "$source_dir/agentos_cmd.py" /usr/local/bin/agentos-cmd
install -m 0755 "$source_dir/scripts/frontend-command.sh" /opt/agentos/frontend/frontend-command
install -m 0644 "$source_dir/python-requirements.txt" /opt/agentos/python-requirements.txt
