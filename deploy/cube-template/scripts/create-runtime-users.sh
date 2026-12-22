#!/bin/sh
set -eu

: "${AGENT_UID:?AGENT_UID 未设置}"
: "${AGENT_RO_UID:?AGENT_RO_UID 未设置}"

command -v useradd >/dev/null 2>&1 || {
    echo '镜像里没有 useradd' >&2
    exit 1
}

ensure_user() {
    name=$1
    uid=$2
    if getent passwd "$name" >/dev/null; then
        current=$(id -u "$name")
        if [ "$current" != "$uid" ]; then
            echo "用户 $name 已存在，uid 是 $current 而不是 $uid" >&2
            exit 1
        fi
        return 0
    fi
    owner=$(getent passwd "$uid" | cut -d: -f1)
    if [ -n "$owner" ]; then
        echo "uid $uid 已被基础镜像的用户 $owner 占用，请用 --build-arg 另选 uid" >&2
        exit 1
    fi
    useradd --uid "$uid" --user-group --create-home --shell /bin/bash "$name"
}

ensure_user agent "$AGENT_UID"
ensure_user agent-ro "$AGENT_RO_UID"
