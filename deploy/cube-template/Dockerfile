# AgentOS 沙箱模板：基于官方 sandbox-code 配置运行身份、命令助手及前端环境。
# 从仓库根目录构建，Dockerfile.dockerignore 只放行模板构建所需文件。

# 基础镜像必须固定 tag，不用 latest：模板 ID 要对应确定的镜像内容。
# 默认值里的 tag 是占位符，原样构建会拉取失败；换成实测过的 tag，或用 --build-arg BASE_IMAGE=... 覆盖。
ARG BASE_IMAGE=cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:REPLACE_WITH_PINNED_TAG
ARG NODE_IMAGE=node:24.24.0-bookworm-slim
ARG DENO_IMAGE=denoland/deno:bin-2.9.9
FROM ${NODE_IMAGE} AS node_runtime
FROM ${DENO_IMAGE} AS deno_runtime
FROM ${BASE_IMAGE}

# 运行身份的 uid 只是约定值，驱动按用户名切换（agent 跑 FULL 档位，agent-ro 跑只读档位）。
ARG AGENT_UID=1000
ARG AGENT_RO_UID=1001

# 构建结束时恢复的默认用户：基础镜像声明了非 root 的 USER 时改成它
# （docker inspect -f '{{.Config.User}}' <基础镜像>），否则其中的服务可能以错误身份启动。
ARG RUNTIME_USER=root

ARG PNPM_VERSION=10.34.10
ARG NPM_REGISTRY=https://registry.npmjs.org/
ARG PYTHON_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple

USER root

COPY --from=node_runtime /usr/local/bin/node /opt/agentos/frontend/bin/node
COPY --from=node_runtime /usr/local/lib/node_modules/npm /opt/agentos/frontend/lib/node_modules/npm
COPY --from=deno_runtime /deno /opt/agentos/frontend/bin/deno
COPY --chmod=0755 deploy/cube-template/frontend-command.sh /opt/agentos/frontend/frontend-command
COPY deploy/cube-template/python-requirements.txt /opt/agentos/python-requirements.txt

# 命令助手使用固定 PATH 和精简环境，工具入口也要能独立找到镜像的缓存与镜像源。
RUN set -eu; \
    ln -sf /opt/agentos/frontend/bin/node /usr/local/bin/node; \
    ln -s ../lib/node_modules/npm/bin/npm-cli.js /opt/agentos/frontend/bin/npm; \
    ln -s ../lib/node_modules/npm/bin/npx-cli.js /opt/agentos/frontend/bin/npx; \
    printf '%s\n' "$NPM_REGISTRY" > /opt/agentos/frontend/npm-registry; \
    for tool in deno npm npx pnpm; do \
        ln -sf /opt/agentos/frontend/frontend-command "/usr/local/bin/$tool"; \
    done; \
    npm install --global --prefix /opt/agentos/frontend --cache /tmp/agentos-npm-cache \
        --ignore-scripts --no-audit --no-fund "pnpm@${PNPM_VERSION}"; \
    rm -rf /tmp/agentos-npm-cache; \
    node --version; \
    deno --version; \
    pnpm --version

# 命令助手依赖 /bin/bash 与 python3（3.8+），Glob / Grep 依赖 ripgrep；缺哪个就用镜像自带的包管理器补装。
RUN set -eu; \
    missing=""; \
    [ -x /bin/bash ] || missing="$missing bash"; \
    command -v python3 >/dev/null 2>&1 || missing="$missing python3"; \
    command -v git >/dev/null 2>&1 || missing="$missing git"; \
    command -v rg >/dev/null 2>&1 || missing="$missing ripgrep"; \
    if [ -n "$missing" ]; then \
        if command -v apt-get >/dev/null 2>&1; then \
            apt-get update; \
            DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends $missing; \
            rm -rf /var/lib/apt/lists/*; \
        elif command -v apk >/dev/null 2>&1; then \
            apk add --no-cache $missing; \
        elif command -v dnf >/dev/null 2>&1; then \
            dnf install -y $missing; \
            dnf clean all; \
        elif command -v yum >/dev/null 2>&1; then \
            yum install -y $missing; \
            yum clean all; \
        else \
            echo "缺少$missing，且镜像里没有可识别的包管理器" >&2; \
            exit 1; \
        fi; \
    fi; \
    git --version; \
    rg --version | head -n 1; \
    python3 -c 'import sys; assert sys.version_info >= (3, 8), sys.version; print(sys.version)'; \
    python3 -m pip --version >/dev/null 2>&1 || { echo '镜像缺少 python3-pip' >&2; exit 1; }; \
    python3 -m pip install \
        --break-system-packages \
        --disable-pip-version-check \
        --no-cache-dir \
        --index-url "$PYTHON_INDEX_URL" \
        --requirement /opt/agentos/python-requirements.txt

# 基础镜像可能已有 uid 1000 的用户（e2b 系镜像常见）。不改名也不复用：镜像里的服务可能按名字引用它，
# 改名会让 49999 端口的探活服务起不来；同一 uid 挂两个名字又会让文件属主含糊。冲突时直接构建失败，
# 由运维用 --build-arg AGENT_UID / AGENT_RO_UID 另选 uid。已存在且 uid 吻合的同名用户直接沿用。
RUN set -eu; \
    command -v useradd >/dev/null 2>&1 || { echo "镜像里没有 useradd" >&2; exit 1; }; \
    ensure_user() { \
        name="$1"; uid="$2"; \
        if getent passwd "$name" >/dev/null; then \
            current="$(id -u "$name")"; \
            if [ "$current" != "$uid" ]; then \
                echo "用户 $name 已存在，uid 是 $current 而不是 $uid" >&2; \
                exit 1; \
            fi; \
            return 0; \
        fi; \
        owner="$(getent passwd "$uid" | cut -d: -f1)"; \
        if [ -n "$owner" ]; then \
            echo "uid $uid 已被基础镜像的用户 $owner 占用，请用 --build-arg 另选 uid" >&2; \
            exit 1; \
        fi; \
        useradd --uid "$uid" --user-group --create-home --shell /bin/bash "$name"; \
    }; \
    ensure_user agent "$AGENT_UID"; \
    ensure_user agent-ro "$AGENT_RO_UID"

# 流水线脚本和沙箱工具都通过 python3 运行，构建阶段用实际运行身份验证常用库可导入。
USER agent
RUN set -eu; \
    python3 -c 'import openpyxl, pandas, pymysql, psycopg2, requests, httpx; print("Python 数据处理依赖检查通过")'

USER root

# /workspace 归 agent；命令状态目录与技能目录归 root，命令改不了。
RUN set -eu; \
    mkdir -p /workspace /var/lib/agentos/cmd /opt/agentos/skills; \
    chown "agent:$(id -g agent)" /workspace; \
    chown root:root /var/lib/agentos/cmd /opt/agentos/skills; \
    chmod 0755 /workspace /var/lib/agentos/cmd /opt/agentos/skills

COPY harness/adapters/sandbox/helper/agentos_cmd.py /usr/local/bin/agentos-cmd
COPY --chmod=0755 deploy/cube-template/frontend-init.sh /usr/local/bin/agentos-frontend-init
COPY --chmod=0755 deploy/cube-template/application.py /usr/local/bin/agentos-application-prepare
COPY deploy/cube-template/protected-files.txt /opt/agentos/protected-files.txt
COPY deploy/cube-template/manifest.json /opt/agentos/manifest.json
COPY deploy/cube-template/application-runtime-sdk/ /opt/agentos/application-runtime-sdk/
COPY deploy/cube-template/frontend-template/ /opt/agentos/frontend-template/

RUN set -eu; \
    ln -s agentos-application-prepare /usr/local/bin/agentos-application-pack; \
    install -d -o agent -g "$(id -gn agent)" /var/cache/agentos/deno

# 用实际运行身份填充依赖缓存，模板目录只保留可复制的源码。
USER agent
RUN set -eu; \
    project="$(mktemp -d)"; \
    agentos-frontend-init "$project/application"; \
    cd "$project/application"; \
    deno install --frozen; \
    rm -rf "$project"

# 从全新的项目目录断网安装、检查和构建，验证依赖确实已缓存。
RUN --network=none set -eu; \
    project="$(mktemp -d)"; \
    agentos-frontend-init "$project/application"; \
    cd "$project/application"; \
    deno install --cached-only --frozen; \
    deno task check; \
    deno task build; \
    test -s dist/index.html; \
    rm -rf "$project"

USER root

# 自检：助手能用镜像里的 python3 跑起来，并按协议输出一行 JSON。
RUN set -eu; \
    chown root:root /usr/local/bin/agentos-cmd; \
    chmod 0755 /usr/local/bin/agentos-cmd; \
    selfcheck="$(mktemp -d)"; \
    /usr/local/bin/agentos-cmd --root "$selfcheck/cmd" list | grep -q '"ok": true'; \
    rm -rf "$selfcheck"

USER ${RUNTIME_USER}
