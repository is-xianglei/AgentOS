#!/bin/sh
set -eu

: "${PYTHON_INDEX_URL:?PYTHON_INDEX_URL 未设置}"

configure_apt_mirror() (
    [ -n "${APT_MIRROR:-}" ] || return 0

    mirror=""
    case "$APT_MIRROR" in
        *[[:space:]@?#]*) ;;
        http://[!/]*|https://[!/]*) mirror=${APT_MIRROR%/} ;;
    esac
    if [ -z "$mirror" ]; then
        echo 'APT_MIRROR 必须是无凭据的 HTTP 或 HTTPS 镜像根地址' >&2
        exit 1
    fi

    escaped_mirror=$(printf '%s' "$mirror" | sed 's/[\\&~]/\\&/g')
    rewritten=$(mktemp)
    trap 'rm -f "$rewritten"' EXIT
    updated=0
    # 仅替换 Debian 官方地址，保留仓库路径、发行版和签名配置。
    debian_source='https?://(deb|security)[.]debian[.]org/(debian(-security)?)([/[:space:]]|$)'
    for sources_file in \
        /etc/apt/sources.list \
        /etc/apt/sources.list.d/*.list \
        /etc/apt/sources.list.d/*.sources
    do
        [ -f "$sources_file" ] || continue
        sed -E "/^[[:space:]]*#/! s~$debian_source~$escaped_mirror/\2\4~g" \
            "$sources_file" > "$rewritten"
        cmp -s "$sources_file" "$rewritten" && continue
        cat "$rewritten" > "$sources_file"
        updated=1
    done

    if [ "$updated" -eq 0 ]; then
        echo 'APT_MIRROR 已设置，但没有找到可替换的 Debian 官方源，沿用基础镜像的 APT 配置' >&2
    fi
)

missing=""
[ -x /bin/bash ] || missing="$missing bash"
command -v python3 >/dev/null 2>&1 || missing="$missing python3"
command -v git >/dev/null 2>&1 || missing="$missing git"
command -v rg >/dev/null 2>&1 || missing="$missing ripgrep"
[ -x /usr/bin/chown ] || missing="$missing coreutils"
if [ ! -x /usr/bin/mount ]; then
    if command -v apt-get >/dev/null 2>&1; then
        missing="$missing mount"
    else
        missing="$missing util-linux"
    fi
fi

if [ -n "$missing" ]; then
    if command -v apt-get >/dev/null 2>&1; then
        configure_apt_mirror
        apt-get update
        DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends $missing
        rm -rf /var/lib/apt/lists/*
    elif command -v apk >/dev/null 2>&1; then
        apk add --no-cache $missing
    elif command -v dnf >/dev/null 2>&1; then
        dnf install -y $missing
        dnf clean all
    elif command -v yum >/dev/null 2>&1; then
        yum install -y $missing
        yum clean all
    else
        echo "缺少$missing，且镜像里没有可识别的包管理器" >&2
        exit 1
    fi
fi

for utility in mount chown; do
    if [ ! -x "/usr/bin/$utility" ]; then
        executable=$(command -v "$utility")
        ln -s "$executable" "/usr/bin/$utility"
    fi
    [ -x "/usr/bin/$utility" ]
done
git --version
rg --version | head -n 1
python3 -c 'import sys; assert sys.version_info >= (3, 8), sys.version; print(sys.version)'
python3 -m pip --version >/dev/null 2>&1 || {
    echo '镜像缺少 python3-pip' >&2
    exit 1
}
python3 -m pip install \
    --break-system-packages \
    --disable-pip-version-check \
    --no-cache-dir \
    --index-url "$PYTHON_INDEX_URL" \
    --requirement /opt/agentos/python-requirements.txt
