# CubeSandbox 沙箱模板

`cube-template` 是一个可以脱离 AgentOS 项目源码独立交付的镜像构建目录。运维只需要拿到这个目录、Docker、基础镜像和依赖仓库访问权限，就可以构建并推送沙箱镜像。

构建上下文由 `Dockerfile.dockerignore` 限定为本目录中的模板、脚本和运行时资源，Dockerfile 不读取项目根目录或 `harness/` 包，因此运维不需要拿到 AgentOS 项目源码。

Cube 模板提供运行环境，工程模板提供应用的初始源码。两者可以独立升级。
开发、预览构建和独立验收实例创建时使用部署配置 `AGENTOS_CUBE_TEMPLATE_ID`。
工程源码、保护清单和 SDK 由后端根据应用版本提供。新镜像可以继续运行历史工程，
前提是工具链、运行用户和依赖来源与这些工程兼容。

## 目录和文件

下面列出镜像构建和后端在运行时使用的文件。`__pycache__`、`node_modules`、`dist` 等本地生成目录不属于交付内容。

```text
cube-template/
├── Dockerfile                         # 定义多阶段镜像构建流程和最终运行用户。
├── Dockerfile.dockerignore            # 限制 Docker 构建上下文，只发送模板所需文件。
├── README.md                          # 说明构建、推送、进入和使用沙箱的方法。
├── agentos_cmd.py                     # 提供后台命令启动、轮询、停止和回收功能的命令助手。
├── application.py                     # 初始化应用目录、安装运行 SDK 和打包预览产物。
├── development_workspace.py           # 由后端下发，管理开发卷、本地生成目录、依赖、快照和命令收尾。
├── manifest.json                      # 记录模板版本、运行 SDK 版本和工具链版本。
├── protected-files.txt                # 列出应用初始化时由平台保护的模板文件。
├── python-requirements.txt            # 列出镜像中预装的 Python 数据处理依赖。
├── application-runtime-sdk/           # 存放只读的应用运行时 SDK 发布文件。
│   ├── manifest.json                  # 记录 SDK 名称、版本、协议版本和入口文件。
│   ├── 1.0.0/                         # 旧版运行时 SDK，供历史应用版本使用。
│   ├── 1.0.1/                         # 过渡版本，保留内嵌动画依赖。
│   ├── 1.1.0/                         # 历史工程的增量预览动画版本。
│   └── 1.2.0/                         # 当前运行时 SDK，支持多光标绘制和自动滚动。
│       ├── actions.ts                 # 提供本体 Action 的调用封装。
│       ├── context.ts                 # 提供页面上下文更新接口。
│       ├── data.ts                    # 提供对象、关联对象和聚合数据查询封装。
│       ├── errors.ts                  # 定义运行时错误和断开连接错误。
│       ├── mod.ts                     # 导出 SDK 的公开接口和预览入口。
│       ├── preview-animation.ts       # 调用 CursorCrew 绘制预览，并跟随光标滚动。
│       ├── runtime.ts                 # 组装运行时客户端和页面能力。
│       ├── transport.ts               # 实现浏览器与 AgentOS 之间的请求传输。
│       ├── types.ts                   # 定义运行时身份、数据和请求的 TypeScript 类型。
│       └── ui.ts                      # 注册和执行受允许的页面 UI 命令。
├── frontend-template/                 # 新应用使用的 React、TypeScript 和 Vite 初始项目。
└── scripts/                           # 构建阶段和沙箱初始化阶段使用的脚本。
    ├── check-python-dependencies.sh  # 以 agent 身份检查常用 Python 库是否可导入。
    ├── create-runtime-users.sh       # 创建或校验 agent 和 agent-ro 运行用户。
    ├── frontend-command.sh           # 为 node、npm、npx、pnpm 和 deno 注入固定运行环境。
    ├── install-assets.sh             # 将交付目录的资源复制到镜像内的固定路径。
    ├── install-frontend-tools.sh     # 安装 Node、Deno、npm、npx 和 pnpm 的镜像入口。
    ├── install-system-dependencies.sh # 补装系统工具并安装 Python 依赖。
    ├── prepare-runtime-layout.sh     # 创建工作区、命令状态、技能和 Deno 缓存目录。
    ├── self-check.sh                 # 验证命令助手可以返回符合协议的 JSON。
    ├── verify-frontend-build.sh      # 在断网条件下安装、检查并构建默认前端模板。
    └── warm-frontend-cache.sh        # 在构建阶段预热 Deno 依赖缓存。
```

## 新应用的 shadcn/ui 组件和开发规范

模板 `react-vite 1.2.3` 使用 Base UI、`base-maia`、Lucide、Tailwind CSS v4 和
Runtime SDK `1.2.0`。内置的 66 项对应 shadcn/ui 的 Components 目录，未引入 AI Elements。

- 63 个组件模块放在 `frontend-template/src/components/ui/`，按需具名导入，例如
  `import { Button } from "@/components/ui/button.tsx"`。入口已提供 Tooltip 和 Toast。
- Data Table、Date Picker 和 Typography 以组合示例交付。
  [示例目录](frontend-template/skills/shadcn/examples/) 另含编辑表单、详情侧栏、仪表盘和滚动区域。
  业务页面写在 `src/`，主题变量在 `src/theme.css` 调整。
- 工坊用草稿绑定的保护清单识别 [模板 Skill](frontend-template/skills/shadcn/SKILL.md)。
  界面任务从 `application_describe_draft` 返回的 `ui_skill.entry` 读取规范，按需查阅规则、
  示例和组件源码。无需给用户逐个安装 Skill 或联网下载组件。

页面滚动由受保护的 `src/main.tsx` 内的 `ScrollArea` 承担，`index.html` 固定加载此入口。
业务代码不能创建带原生滚动条的容器。独立滚动区使用 `ScrollArea`，对话使用 `MessageScroller`。
全局样式兜底隐藏动态内容的原生条，不能替代组件提供的可操作滑块。
从旧模板升级前，将自定义页面标题等入口逻辑移到应用组件，升级会恢复受保护的入口文件。

开发预览使用 6 个光标以 1.5 倍速绘制，最多处理 250 个任务，长页面自动向下跟随光标。
已发布应用不播放开发预览动画。SDK 沿用 `@bokijonovm/cursorcrew@0.1.2`，升级时请确认
旧工程的 `package.json` 和 `deno.lock` 已包含该依赖。已有对应依赖缓存的运行镜像可以继续使用。

维护组件时同步更新依赖与 `deno.lock`、规则、示例、`protected-files.txt` 和模板版本。
保护清单按文件列出，不能使用目录或通配符。历史草稿继续使用原工程基线。
显式升级工程时，先处理新增保护文件与业务文件的冲突，合并应用依赖、锁文件和主题样式，
再保存并验证预览。只更换运行镜像时，以上文件保持原样。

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
  -t agentos-sandbox:runtime-1 \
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

默认构建 `runtime-cached`。BuildKit 临时只读挂载当前工程及 SDK，用于预热和离线验证，
最终镜像只保留工具、命令助手和依赖缓存。加 `--target runtime` 可跳过前端缓存预热及验收，
适用于已有可用依赖源的部署。镜像标签可独立命名，示例使用 `runtime-1`。

默认构建包括以下校验。

- 检查 Python 依赖是否可导入。
- 预热模板的 Deno 依赖缓存。
- 断网执行 `deno install --cached-only --frozen`。
- 执行 `deno task check`，并对所有内置组件和组合示例执行 `deno check --cached-only`。
- 在临时工程中分别构建默认入口和导入全部组件、示例的测试入口。
- 检查 `agentos-cmd` 的协议输出。

## 推送到私有镜像仓库

以下示例使用 `registry.example.com`，请替换成实际的私有仓库地址和项目路径。

```bash
REGISTRY=registry.example.com
IMAGE="$REGISTRY/agentos/agentos-sandbox:runtime-1"

docker login "$REGISTRY"
docker tag agentos-sandbox:runtime-1 "$IMAGE"
docker push "$IMAGE"
```

推送完成后可以查看仓库返回的 digest：

```bash
docker image inspect "$IMAGE" --format '{{index .RepoDigests 0}}'
```

镜像 digest 可以另存于部署记录，工程发布清单无需填写。不要把仓库密码、Token 或完整私有连接串写入 README、脚本或 Git。

## 应用开发沙箱如何挂载草稿

每个草稿使用一个独立的 Cube JuiceFS 卷，挂载到 `/mnt/agentos`。新建开发沙箱时，
后端将 `development_workspace.py`、`application.py`、历史版本对应的 `protected-files.txt`
及经 SHA-256 验证的 `runtime-sdk.zip` 写入 `/opt/agentos`。

首次使用时，助手从已保存的源码包初始化卷。重建沙箱时，助手核对版本标记和保护文件，
重新连接原卷并保留未保存的工作。缺少已初始化的卷或版本标记不匹配时，初始化会失败。

自定义基础镜像需保留 Python 3.8 及以上版本、可读的 Linux `/proc` 和切换身份能力。
`/opt` 及 `/opt/agentos` 由 root 持有，组和其他用户不能写入。运行用户 `agent` 和
`agent-ro` 使用各自的非 root 身份与主组，`agent-ro` 不能加入 `agent` 主组。
镜像须提供可执行的 `/usr/bin/mount` 和 `/usr/bin/chown`，允许受信的初始化助手在沙箱挂载命名空间内执行
`/usr/bin/mount --bind`。不要把挂载权限交给运行用户。安装依赖和运行开发命令均使用
`agent` 身份。为沙箱本地可写层预留依赖、缓存和构建产物所需空间。

```text
/workspace/application -> /mnt/agentos/draft/project
/workspace/generated/                 # 当前沙箱的本地目录
├── node_modules/
├── dist/
├── .vite/
└── .deno/
/mnt/agentos/draft/
├── version                           # 平台写入的草稿版本 ID
├── project/                          # 源码、清单、锁文件及只读的平台文件
└── previous-<目录名>-<随机标识>/      # 仅在迁移旧目录时产生
```

助手将 `/workspace/generated` 下的四个目录分别绑定挂载到工程根目录的同名位置。
目录内容随沙箱回收而丢弃。不要把源码写入这些位置，或用 `rm -rf` 删除整个挂载点。
后者可能先清空内容，再因挂载点忙而失败。

旧卷内非空或属主非 root 的同名目录会整体移到 `draft/previous-<目录名>-<随机标识>`。
备份不进入源码包，重挂时不会自动恢复或清理，随卷退役一起删除。空的 root 目录通过
权限检查后可复用。同名文件或链接会使初始化失败。

创建或重建开发实例时，平台将依赖清单复制到本地临时目录，先用
`deno install --cached-only --frozen` 尝试离线安装，保持原锁文件不变。
安装结果缺失或清单发生变化时，下一次应用 Bash 执行前按出网策略尝试
`deno install --frozen`。没有互联网权限且无放行目标时仍加 `--cached-only`。
安装失败时仍可编辑文件和运行修复命令。联网安装返回错误后，相同清单在 60 秒内跳过
自动重试，修改清单可立即重试。日常开发无需重复安装或改用 `npm install`。

应用开发命令以前台方式执行，结束后会清理派生进程。`application_save_draft` 将工程源码保存为
可构建的版本，排除 `node_modules`、`.git`、根目录构建产物和未完成写入的临时文件。
卷需要保留 POSIX 权限和粘滞位，并支持文件同步、同目录原子替换。
普通会话、预览构建和独立验收沙箱均不挂载开发卷。

## 独立验收如何检查已保存草稿

草稿已保存且没有未保存的改动时，内置 `verification` 可以在独立沙箱中读取该版本的源码。
平台按出网策略安装依赖，验收进程以 `agent-ro` 身份在 `/workspace/application` 运行前台检查。
源码只读，依赖、缓存、预设产物和临时文件均留在验收实例内。验收结束后释放实例。

验收时先执行 `deno task check`。需要打包时用 `deno task build --configLoader native`，
避免 Vite 向只读源码目录写入临时配置文件。开发和预览构建仍使用 `deno task build`。

## 预览构建沙箱如何初始化项目

预览构建从已保存的版本取源码，并在独立的沙箱中执行以下步骤。

1. 后端核验源码包、保护文件和 SDK 摘要，向新实例的 `/opt/agentos` 写入
   `application.py`、`protected-files.txt`、`runtime-sdk.zip` 和完整的 `source.zip`。
   未编辑过的工程也使用已登记的源码制品。
2. 后端执行 `python3 -I -S /opt/agentos/application.py prepare <应用ID> <版本ID> <SDK运行版本>`。
   助手替换同名 SDK 目录，解包源码，设置保护文件权限，删除临时源码包并建立工程入口。
3. `agent` 在 `/workspace/application` 运行 `deno install --frozen`，出网关闭且没有放行目标时
   加上 `--cached-only`。依赖缓存需覆盖工程锁文件，缺失时应补齐缓存或配置可访问的依赖源。
4. 依次启动 Vite、运行 `deno task check` 和 `deno task build`，再以普通用户执行
   `python3 -I -S /opt/agentos/application.py pack`。预览归档经后端验证后再登记。

预览构建过程中产生的文件主要位于以下目录。

```text
/workspace/
├── application -> /workspace/<application_id>/<version_id>/application_source
├── <application_id>/
│   └── <version_id>/
│       ├── application_source/       # 本次构建恢复的应用源码
│       └── application_dict/         # 打包预览后由 dist 改名保留的静态文件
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

# 仅在后端已初始化的测试实例中，以 agent 身份进入应用目录
cd /workspace/application

# 开发沙箱已自动准备依赖，按需检查类型或构建
deno task check
deno task build

# 检查模板内的工具版本和文件
node --version
deno --version
pnpm --version
rg --files /workspace/application

# 仅在独立调试沙箱中启动开发服务器，默认监听 5173
deno task dev
```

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
  --image <私有仓库>/agentos/agentos-sandbox:runtime-1 \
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

### 更新工程模板

修改初始源码、保护清单或工程工具版本时，更新 `manifest.json` 中的 `version_number`。
SDK 变更时新增版本目录，同时更新 `runtime_sdk_version` 和后端的
[SDK 版本映射](../../application/runtime_versions.py)。随后端交付历史 SDK 和两份 Python 助手。
部署时可提前登记，创建新应用时也会自动登记。已登记版本的内容不可变。

历史 SDK 包 `1.0.1` 的导入目录和握手版本均为 `1.1.0`，其动画依赖内嵌在原包中。
按登记的包版本读取和校验归档，再按运行版本安装。两个包不能互换。

### 更换运行镜像

1. 工具链、系统依赖或离线缓存需要变化时，构建并注册新的 Cube 模板。保留运行用户的
   UID 和 GID，核对命令助手、绑定挂载权限、Python、Deno 和 Node 兼容性。
2. 用新旧工程的副本验证编辑、卷重挂、本地目录挂载、依赖安装、预览打包和独立验收。
   离线部署还要覆盖历史锁文件及用户额外添加的依赖。
3. 更新 `AGENTOS_CUBE_TEMPLATE_ID` 并重启相关服务。兼容的开发实例会继续复用。
   若原实例已回收或确认使用不支持本地挂载的旧助手，下次操作工程时会重建实例并挂回原卷。
   新构建使用认领时的运行模板，记录在 `application_builds.runtime_template_ref`。
4. 回退运行环境时恢复上一个兼容模板 ID 并重启服务。待旧实例退役且不再需要回退后，
   可以清理旧镜像。保留工程制品、历史 SDK 和 JuiceFS 数据。
