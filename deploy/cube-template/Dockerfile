# AgentOS 沙箱模板。构建上下文就是当前目录cube-template

# 基础镜像必须固定 tag，不用 latest。
ARG BASE_IMAGE=cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:REPLACE_WITH_PINNED_TAG
ARG NODE_IMAGE=node:24.24.0-bookworm-slim
ARG DENO_IMAGE=denoland/deno:bin-2.9.9
FROM ${NODE_IMAGE} AS node_runtime
FROM ${DENO_IMAGE} AS deno_runtime
FROM ${BASE_IMAGE}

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

# 运行时工具从对应官方运行时镜像提取，模板资源由当前目录的构建脚本
COPY --from=node_runtime /usr/local/bin/node /opt/agentos/frontend/bin/node
COPY --from=node_runtime /usr/local/lib/node_modules/npm /opt/agentos/frontend/lib/node_modules/npm
COPY --from=deno_runtime /deno /opt/agentos/frontend/bin/deno
COPY . /opt/agentos/build-context/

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

# 用实际运行身份填充依赖缓存，模板目录只保留可复制的源码。
USER agent
RUN /opt/agentos/build-context/scripts/warm-frontend-cache.sh

# 从全新的项目目录断网安装、检查和构建，验证依赖确实已缓存。
RUN --network=none /opt/agentos/build-context/scripts/verify-frontend-build.sh

USER root
RUN /opt/agentos/build-context/scripts/self-check.sh && rm -rf /opt/agentos/build-context

USER ${RUNTIME_USER}
