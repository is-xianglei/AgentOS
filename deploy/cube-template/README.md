# CubeSandbox 沙箱模板

`cube-template` 是一个可以脱离 AgentOS 项目源码独立交付的镜像构建目录。运维只需要拿到这个目录、Docker、基础镜像和依赖仓库访问权限，就可以构建并推送沙箱镜像。

构建上下文由 `Dockerfile.dockerignore` 限定为本目录中的模板、脚本和运行时资源，Dockerfile 不读取项目根目录或 `harness/` 包，因此运维不需要拿到 AgentOS 项目源码。

## 目录和文件

下面的树形结构只列出交付和构建需要的文件，`__pycache__`、`node_modules`、`dist` 等本地生成目录不属于交付内容。

```text
cube-template/
├── Dockerfile                         # 定义多阶段镜像构建流程和最终运行用户。
├── Dockerfile.dockerignore            # 限制 Docker 构建上下文，只发送模板所需文件。
├── README.md                          # 说明构建、推送、进入和使用沙箱的方法。
├── agentos_cmd.py                     # 提供后台命令启动、轮询、停止和回收功能的命令助手。
├── application.py                     # 初始化应用目录、安装运行 SDK 和打包预览产物。
├── manifest.json                      # 记录模板版本、运行 SDK 版本和工具链版本。
├── protected-files.txt                # 列出应用初始化时由平台保护的模板文件。
├── python-requirements.txt            # 列出镜像中预装的 Python 数据处理依赖。
├── application-runtime-sdk/           # 存放只读的应用运行时 SDK 发布文件。
│   ├── manifest.json                  # 记录 SDK 名称、版本、协议版本和入口文件。
│   ├── 1.0.0/                         # 旧版运行时 SDK，供历史应用版本使用。
│   └── 1.1.0/                         # 当前运行时 SDK，包含预览增量动画能力。
│       ├── actions.ts                 # 提供本体 Action 的调用封装。
│       ├── context.ts                 # 提供页面上下文更新接口。
│       ├── data.ts                    # 提供对象、关联对象和聚合数据查询封装。
│       ├── errors.ts                  # 定义运行时错误和断开连接错误。
│       ├── mod.ts                     # 导出 1.1.0 SDK 的公开接口和预览入口。
│       ├── preview-animation.ts       # 比较区域版本并执行预览增量动画，调用固定的 CursorCrew npm 包。
│       ├── runtime.ts                 # 组装运行时客户端和页面能力。
│       ├── transport.ts               # 实现浏览器与 AgentOS 之间的请求传输。
│       ├── types.ts                   # 定义运行时身份、数据和请求的 TypeScript 类型。
│       └── ui.ts                      # 注册和执行受允许的页面 UI 命令。
├── frontend-template/                 # 新应用使用的 React、TypeScript 和 Vite 初始项目。
└── scripts/                           # 构建阶段和沙箱初始化阶段使用的脚本。
    ├── check-python-dependencies.sh  # 以 agent 身份检查常用 Python 库是否可导入。
    ├── create-runtime-users.sh       # 创建或校验 agent 和 agent-ro 运行用户。
    ├── frontend-command.sh           # 为 node、npm、npx、pnpm 和 deno 注入固定运行环境。
    ├── frontend-init.sh              # 将镜像内的前端模板复制到新的应用目录。
    ├── install-assets.sh             # 将交付目录的资源复制到镜像内的固定路径。
    ├── install-frontend-tools.sh     # 安装 Node、Deno、npm、npx 和 pnpm 的镜像入口。
    ├── install-system-dependencies.sh # 补装系统工具并安装 Python 依赖。
    ├── prepare-runtime-layout.sh     # 创建工作区、命令状态、技能和 Deno 缓存目录。
    ├── self-check.sh                 # 验证命令助手可以返回符合协议的 JSON。
    ├── verify-frontend-build.sh      # 在断网条件下安装、检查并构建默认前端模板。
    └── warm-frontend-cache.sh        # 在构建阶段预热 Deno 依赖缓存。
```

## 构建沙箱镜像

### 1. 准备基础镜像

将 `REPLACE_WITH_PINNED_TAG` 换成已经验证过的固定 tag，也可将 `BASE_IMAGE` 整体换成带 digest 的镜像引用。拉取基础镜像后查询默认用户。

```bash
BASE_IMAGE='cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:REPLACE_WITH_PINNED_TAG'
docker pull --platform linux/amd64 "$BASE_IMAGE"
docker image inspect --format '{{.Config.User}}' "$BASE_IMAGE"
```

输出不是空字符串且不是 `root` 时，把该用户名传给 `RUNTIME_USER`。

### 2. 执行构建

在有 Docker 的服务器上进入 `cube-template` 目录并执行以下命令。将 `mirrors.example.com` 换成实际镜像站，`--platform` 需与沙箱节点架构一致。

```bash
cd cube-template

docker build --progress=plain \
  --platform linux/amd64 \
  --build-arg BASE_IMAGE="$BASE_IMAGE" \
  --build-arg APT_MIRROR=https://mirrors.example.com \
  --build-arg RUNTIME_USER=root \
  -t agentos-sandbox:1.1.0 \
  .
```

`APT_MIRROR` 填写无凭据的 HTTP 或 HTTPS 镜像根地址。镜像站需要同时提供 `/debian` 和 `/debian-security`，参数值末尾无需加这两个路径。脚本在需要通过 APT 补装系统包时切换 Debian 官方源，并保留发行版和签名配置。省略该参数时沿用基础镜像的源。

基础镜像已有 uid 1000 或 1001 的其他用户时，可将 `--build-arg AGENT_UID=1100` 和 `--build-arg AGENT_RO_UID=1101` 加入上述命令，数字换成实际未占用的 uid。

需要使用内网依赖镜像时，可以传入以下构建参数：

```bash
--build-arg NPM_REGISTRY=https://<内网 npm 镜像>/ \
--build-arg PYTHON_INDEX_URL=https://<内网 Python 镜像>/simple \
--build-arg NODE_IMAGE=<内网 Node 镜像> \
--build-arg DENO_IMAGE=<内网 Deno 镜像>
```

构建阶段会执行以下校验：

- 检查 Python 依赖是否可导入。
- 预热模板的 Deno 依赖缓存。
- 断网执行 `deno install --cached-only --frozen`。
- 执行 `deno task check` 和 `deno task build`。
- 检查 `agentos-cmd` 的协议输出。

## 推送到私有镜像仓库

以下示例使用 `registry.example.com`，请替换成实际的私有仓库地址和项目路径。

```bash
REGISTRY=registry.example.com
IMAGE="$REGISTRY/agentos/agentos-sandbox:1.1.0"

docker login "$REGISTRY"
docker tag agentos-sandbox:1.1.0 "$IMAGE"
docker push "$IMAGE"
```

推送完成后可以查看仓库返回的 digest：

```bash
docker image inspect "$IMAGE" --format '{{index .RepoDigests 0}}'
```

如果部署登记流程需要镜像摘要，再将最终 digest 记录到对应的发布清单或部署配置中。不要把仓库密码、Token 或完整私有连接串写入 README、脚本或 Git。

## 沙箱如何自动初始化前端项目

镜像本身只提供模板和工具链，AgentOS 在创建应用开发沙箱后完成项目初始化，流程如下：

1. AgentOS 以管理身份向 `/workspace` 写入 `application.py`、`runtime-sdk.zip`，如果有用户源码还会写入 `source.zip`。
2. AgentOS 执行 `python3 -I /workspace/application.py prepare <application_id> <version_id> <sdk_version>`。
3. 没有用户源码时，`application.py` 调用 `/usr/local/bin/agentos-frontend-init`，把 `/opt/agentos/frontend-template/` 复制到临时的应用目录。
4. 有用户源码时，先从 `source.zip` 恢复源码，并校验保护清单中的平台文件是否存在。
5. 初始化完成后，应用源码位于 `/workspace/<application_id>/<version_id>/application_source/`。
6. `/workspace/application` 是指向当前应用源码目录的符号链接，AgentOS 后续统一使用这个路径。
7. AgentOS 以 `agent` 身份在 `/workspace/application` 中执行 `deno install`、`deno task dev`、`deno task check` 和 `deno task build`。

应用开发过程中产生的文件主要位于：

```text
/workspace/
├── application -> /workspace/<application_id>/<version_id>/application_source
├── <application_id>/
│   └── <version_id>/
│       ├── application_source/       # Agent 创建和修改的应用源码
│       └── application_dict/         # 打包预览后由 dist 改名保留的静态文件
├── application.py                    # 平台初始化和预览打包程序
├── runtime-sdk.zip                   # 本次应用使用的 SDK 临时包
├── source.zip                        # 有用户源码时的临时源码包
└── preview.zip                       # 打包后的预览产物
```

## 进入沙箱和常用命令

### 进入沙箱

需要先拿到目标沙箱的 `sandbox_id`。`cubecli` 和 `cubemastercli` 是 CubeSandbox 平台的外部运维工具，不在本目录生成，也不在 AgentOS 镜像内。使用前请确认它们已按现场 Cube 版本安装并配置。

在目标 Cubelet 所在的计算节点上，使用 `cubecli` 进入沙箱：

```bash
cubecli exec -it <sandbox_id> bash
```

如果运维人员不在目标计算节点，先通过 CubeMaster 查询沙箱所在节点，再登录对应计算节点执行上面的命令。`cubecli exec` 进入的是沙箱容器或 rootfs 视图，不等同于进入底层 guest MVM；排查虚拟机级问题需要使用 Cube 平台提供的底层调试工具。

AgentOS 自身通过 CubeSandbox Python SDK 管理沙箱，不会为应用暴露 SSH 入口，也不会把沙箱当作 Docker 容器使用。需要从控制面连接或恢复沙箱时，使用 `Sandbox.connect`：

```python
from cubesandbox import Config, Sandbox

config = Config(
    api_url="https://<cube-api>",
    api_key="<api-key>",
    sandbox_domain="cube.app",
)
sandbox = Sandbox.connect("<sandbox_id>", timeout=900, config=config)
result = sandbox.commands.run(
    "id && pwd && ls -la /workspace",
    timeout=30,
    cwd="/workspace",
    user="root",
)
print(result.stdout)
sandbox.close()
```

SDK 也提供 PTY 接口用于交互式调试，但 AgentOS 当前的应用开发流程使用 `commands.run` 和 `agentos-cmd`，不依赖 PTY。

### 进入后常用命令

```bash
# 查看身份、目录和环境
id
pwd
ls -la /workspace

# 初始化一个新的前端模板项目
agentos-frontend-init /workspace/application

# 进入当前应用目录
cd /workspace/application

# 使用镜像缓存安装依赖
deno install --cached-only --frozen

# 启动开发服务器，默认监听 5173
deno task dev

# 类型检查和生产构建
deno task check
deno task build

# 检查模板内的工具版本和文件
node --version
deno --version
pnpm --version
rg --files /workspace/application
```

`agentos-frontend-init` 只接受一个不存在的目标目录，默认目标是 `/workspace/application`。AgentOS 自动初始化时已经完成这一步，不要在已有应用目录上重复执行。

### 命令助手 `agentos-cmd`

AgentOS 的后台命令由 `/usr/local/bin/agentos-cmd` 管理，状态目录是 `/var/lib/agentos/cmd`。常用子命令如下：

```bash
# 查看所有命令
agentos-cmd list

# 查看指定命令
agentos-cmd inspect --id <command_id>

# 读取指定命令的增量输出
agentos-cmd poll --id <command_id> --max-bytes 65536

# 停止指定命令
agentos-cmd stop --id <command_id> --reason requested

# 清理旧的终态命令目录
agentos-cmd gc --older-than 86400
```

通常不需要直接调用 `agentos-cmd start`，因为 AgentOS 后端会负责生成规范参数、命令 ID、运行身份、超时和环境变量。

### Cube 运维命令

```bash
# 在控制面查看沙箱
cubemastercli --address <cubemaster-host> --port 8089 list --all

# 查看某个沙箱
cubemastercli --address <cubemaster-host> --port 8089 info --sandboxid <sandbox_id>

# 在目标计算节点进入沙箱
cubecli exec -it <sandbox_id> bash

# 查看 cubecli 帮助
cubecli --help
cubemastercli --help
```

`cubemastercli` 用于集群级操作，`cubecli` 用于目标计算节点上的本地操作；执行删除、清理和其他变更命令前，先确认目标 `sandbox_id` 和所在节点。

官方工具说明可参考 [CubeSandbox CLI Tools](https://docs.cubesandbox.com/guide/cli-tools.html) 和 [CubeSandbox Python SDK](https://docs.cubesandbox.com/guide/tutorials/sdk/python)。

## 模板注册

镜像推送完成后注册模板：

```bash
cubemastercli tpl create-from-image \
  --image <私有仓库>/agentos/agentos-sandbox:1.1.0 \
  --writable-layer-size <按工作区大小设置> \
  --expose-port 49999 \
  --expose-port 49983 \
  --probe 49999
```

如果需要从外部访问前端开发服务器，再增加 `--expose-port 5173`。得到的 `template_id` 写入 `AGENTOS_CUBE_TEMPLATE_ID`。

完成数据库迁移后，在 AgentOS 后端仓库根目录登记应用模板：

```bash
uv run main.py register-application-template
```

## 升级模板

修改前端模板、SDK、保护清单、工具链或 Python 依赖后：

1. 更新 `manifest.json` 中的 `version_number` 和 `runtime_sdk_version`。
2. 如有 SDK 变更，新增版本目录，不覆盖历史 SDK 文件。
3. 重新构建并推送镜像。
4. 注册新的 Cube 模板并更新 `AGENTOS_CUBE_TEMPLATE_ID`。
5. 如部署流程要求，更新发布清单中的镜像 digest。

历史模板引用的 SDK 目录和镜像需要保留，避免旧应用无法继续开发。
