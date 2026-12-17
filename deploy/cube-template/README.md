# CubeSandbox 模板

镜像以官方 `sandbox-code` 为基础，提供以下环境。

- 运行身份 `agent`（1000）与 `agent-ro`（1001）
- `/workspace`（归 agent）、`/var/lib/agentos/cmd` 与 `/opt/agentos/skills`（归 root）
- 命令助手 `/usr/local/bin/agentos-cmd`，复制自 `harness/adapters/sandbox/helper/agentos_cmd.py`
- git、ripgrep、python3（3.8+），基础镜像缺少时补装
- Python 常用库 requests、httpx、pandas、PyMySQL、openpyxl 和 psycopg2-binary
- Node.js、Deno 和 pnpm，以及带 React、TypeScript 和 Vite 的前端模板
- 模板的 Deno 依赖缓存，镜像构建时预热并验证离线安装
- 只读运行 SDK 目录 `/opt/agentos/application-runtime-sdk/<版本>/`，由 Deno 与 Vite 共同引用

Docker 构建上下文通过 `Dockerfile.dockerignore` 限定为命令助手、Python 依赖清单、前端模板及其脚本。

## 构建与推送

先选定基础镜像的固定 tag 或摘要，并查询默认用户。

```bash
docker inspect -f '{{.Config.User}}' cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:<tag>
```

输出不是空也不是 `root` 时，构建加上 `--build-arg RUNTIME_USER=<该用户>`。

在仓库根目录构建。`--platform` 应与沙箱节点架构一致，以下示例使用 `linux/amd64`。

```bash
docker build \
  --platform linux/amd64 \
  -f deploy/cube-template/Dockerfile \
  --build-arg BASE_IMAGE=cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:<tag> \
  -t <镜像仓库>/agentos-sandbox:<版本> \
  .

docker push <镜像仓库>/agentos-sandbox:<版本>
```

基础镜像已有 uid 1000 或 1001 的其他用户时构建会失败，用 `--build-arg AGENT_UID=…`、`--build-arg AGENT_RO_UID=…` 另选 uid。

需要从内网取依赖时，构建传入 `--build-arg NPM_REGISTRY=https://<内网 npm 镜像>/`。
此地址会写入镜像作为 Deno、npm 和 pnpm 的默认 registry，请使用无凭据的 URL。
运行时沿用镜像构建时的 registry，可以复用其对应的 Deno 缓存。
Node.js 和 Deno 的镜像地址也可以通过 `NODE_IMAGE` 和 `DENO_IMAGE` 指定为内网镜像仓库的固定版本。
如需更换 pnpm 版本，使用 `PNPM_VERSION`。
Python 依赖从 `deploy/cube-template/python-requirements.txt` 安装。需要使用内网 Python
镜像时，构建传入 `--build-arg PYTHON_INDEX_URL=https://<内网 Python 镜像>/simple`。

## 沙箱内初始化和运行

以 `agent` 身份在新沙箱内执行以下命令。

```bash
agentos-frontend-init
cd /workspace/application
deno install --cached-only --frozen
deno task dev
```

初始化命令只向新目录复制模板，也可以传入其他目标路径。Deno 从镜像内的
`/var/cache/agentos/deno` 复用当前平台的依赖，并在工作目录生成 `node_modules`。
新增或修改依赖时使用 `deno install` 更新锁文件并补齐缓存，缓存缺失的依赖按 registry 配置下载。
`deno task check` 执行类型检查，`deno task build` 生成 `dist/`。Vite 的版本随项目 `deno.lock` 固定。

修改模板依赖后，在模板目录执行 `deno install` 并提交更新的 `deno.lock`。
镜像构建会先按锁文件预热缓存，再在空目录断网安装、检查和构建一次。

## 注册模板

```bash
cubemastercli tpl create-from-image \
  --image <镜像仓库>/agentos-sandbox:<版本> \
  --writable-layer-size <按工作区大小定> \
  --expose-port 49999 --expose-port 49983 --probe 49999
```

得到的 `template_id` 写入 `AGENTOS_CUBE_TEMPLATE_ID`。
开发服务器监听沙箱内的 `5173` 端口。需要经 CubeSandbox 代理访问时，注册模板时再加 `--expose-port 5173`。

在部署目录的 `deploy/cube-template/manifest.json` 中核对模板版本、SDK 及工具链。
镜像仓库提供内容摘要时，将推送结果中的 `sha256:` 和 64 位小写十六进制值一起写入顶层
`image_digest`。仅有 Cube 模板 ID 时，平台记录 `cube:<template_id>` 作为调度引用。
完成数据库迁移后，在后端仓库根目录执行以下命令，归档源码并登记模板。

```bash
uv run main.py register-application-template
```

首次创建应用也会执行同一登记逻辑。所有节点需要部署相同的清单、SDK 和模板源码。

## 升级

修改前端模板、SDK、保护清单、工具链或 Python 依赖后，递增清单中的 `version_number`，发布新镜像、
注册新模板并更新 `AGENTOS_CUBE_TEMPLATE_ID`。SDK 代码有变动时使用新 SDK 版本目录，
同步更新模板内的 Deno 和 Vite 引用。保留历史发布版所引用的 Cube 模板和 SDK 目录，
以便基于旧版本继续开发。命令助手的协议主版本 `v` 与后端不一致时，驱动会报模板过期。
