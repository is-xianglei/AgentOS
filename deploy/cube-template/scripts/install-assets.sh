#!/bin/sh
set -eu

source_dir=${1:?请传入模板构建资源目录}

install -d /opt/agentos/frontend /opt/agentos/application-runtime-sdk /opt/agentos/frontend-template
install -m 0755 "$source_dir/agentos_cmd.py" /usr/local/bin/agentos-cmd
install -m 0755 "$source_dir/scripts/frontend-command.sh" /opt/agentos/frontend/frontend-command
install -m 0755 "$source_dir/scripts/frontend-init.sh" /usr/local/bin/agentos-frontend-init
install -m 0755 "$source_dir/application.py" /usr/local/bin/agentos-application-prepare
install -m 0644 "$source_dir/protected-files.txt" /opt/agentos/protected-files.txt
install -m 0644 "$source_dir/manifest.json" /opt/agentos/manifest.json
install -m 0644 "$source_dir/python-requirements.txt" /opt/agentos/python-requirements.txt
cp -R "$source_dir/application-runtime-sdk/." /opt/agentos/application-runtime-sdk/
cp -R "$source_dir/frontend-template/." /opt/agentos/frontend-template/
