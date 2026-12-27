# AgentOS 通用运行镜像，构建上下文为当前目录 cube-template。

# 基础镜像必须固定 tag，不用 latest。
ARG BASE_IMAGE=cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:REPLACE_WITH_PINNED_TAG
ARG NODE_IMAGE=node:24.24.0-bookworm-slim
ARG DENO_IMAGE=denoland/deno:bin-2.9.9
FROM ${NODE_IMAGE} AS node_runtime
FROM ${DENO_IMAGE} AS deno_runtime
FROM ${BASE_IMAGE} AS runtime

# 运行身份的 uid 只是约定值，驱动按用户名切换。
ARG AGENT_UID=1000
ARG AGENT_RO_UID=1001

# 基础镜像声明了非 root 的 USER 时改成它，否则其中的服务可能以错误身份
# 启动。
ARG RUNTIME_USER=root
# pnpm 版本
ARG PNPM_VERSION=10.34.10
# npm 镜像源
ARG NPM_REGISTRY=https://registry.npmjs.org/
# Python 镜像源
ARG PYTHON_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple
# Debian 镜像源
ARG APT_MIRROR=https://mirrors.aliyun.com

USER root

# 运行时只保留工具及命令助手，SDK 和工程源码由后端按应用版本下发。
COPY --from=node_runtime /usr/local/bin/node /opt/agentos/frontend/bin/node
COPY --from=node_runtime /usr/local/lib/node_modules/npm /opt/agentos/frontend/lib/node_modules/npm
COPY --from=deno_runtime /deno /opt/agentos/frontend/bin/deno
COPY agentos_cmd.py python-requirements.txt /opt/agentos/build-context/
COPY scripts/ /opt/agentos/build-context/scripts/

RUN /opt/agentos/build-context/scripts/install-assets.sh /opt/agentos/build-context

# 安装 Node、Deno、npm、npx 与 pnpm，并固定命令助手需要的 registry。
RUN NPM_REGISTRY="$NPM_REGISTRY" PNPM_VERSION="$PNPM_VERSION" /opt/agentos/build-context/scripts/install-frontend-tools.sh

# 补齐命令助手需要的系统工具与 Python 依赖。
RUN APT_MIRROR="$APT_MIRROR" PYTHON_INDEX_URL="$PYTHON_INDEX_URL" /opt/agentos/build-context/scripts/install-system-dependencies.sh

# 基础镜像可能已有相同 uid 的用户，冲突时直接失败并提示运维改参数。
RUN AGENT_UID="$AGENT_UID" AGENT_RO_UID="$AGENT_RO_UID" /opt/agentos/build-context/scripts/create-runtime-users.sh

# 验证常用库是否可导入
USER agent
RUN /opt/agentos/build-context/scripts/check-python-dependencies.sh

USER root
RUN /opt/agentos/build-context/scripts/prepare-runtime-layout.sh
RUN /opt/agentos/build-context/scripts/self-check.sh && rm -rf /opt/agentos/build-context
USER ${RUNTIME_USER}

# 默认额外预热依赖。仅构建通用工具时指定 --target runtime。
FROM runtime AS runtime-cached
USER agent
RUN --mount=type=bind,source=scripts,target=/tmp/build-scripts \
    --mount=type=bind,source=frontend-template,target=/tmp/build-project \
    --mount=type=bind,source=application-runtime-sdk,target=/opt/agentos/application-runtime-sdk \
    /tmp/build-scripts/warm-frontend-cache.sh

# 在独立目录断网验收，工程和 SDK 的只读挂载不会写入镜像层。
RUN --network=none \
    --mount=type=bind,source=scripts,target=/tmp/build-scripts \
    --mount=type=bind,source=frontend-template,target=/tmp/build-project \
    --mount=type=bind,source=application-runtime-sdk,target=/opt/agentos/application-runtime-sdk \
    /tmp/build-scripts/verify-frontend-build.sh
USER ${RUNTIME_USER}
