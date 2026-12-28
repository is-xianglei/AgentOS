# 部署应用开发工作区的 JuiceFS 卷

每个应用草稿使用一个独立的 Cube 持久卷。沙箱可以暂停、销毁和重建。
新沙箱重新挂载原卷，保留尚未保存的源码。开发工具从 `/workspace/application`
进入工程，该入口指向读写卷 `/mnt/agentos` 下的 `draft/project`。
首次初始化从已保存的源码包恢复，后续挂载会校验草稿标记和权限。
已初始化的卷丢失时应先恢复原卷，避免用空卷覆盖未保存的工作。

编辑文件只更新开发卷。`application_save_draft` 才会保存源码快照并触发构建。
应用构建和发布使用已保存的版本。普通会话、预览构建和独立验收沙箱不挂载开发卷。
当前 CubeMaster 会拒绝带可写插件卷的 `fs-only` 快照。请独立备份 JuiceFS，
避免将暂停沙箱或镜像快照作为源码备份。

## 工程文件放在哪里

| 位置 | 内容 | 实例回收后 |
| --- | --- | --- |
| JuiceFS 的 `/mnt/agentos/draft/project` | 源码、依赖清单、锁文件及模板保护文件 | 随原卷保留，包括未保存的改动 |
| 沙箱本地的 `/workspace/generated` | 工程根目录下的 `node_modules`、`dist`、`.vite`、`.deno` | 丢弃，新实例按需重建 |
| 沙箱本地的 `/var/cache/agentos/deno` | 镜像预热的 Deno 缓存和实例运行期间新增的缓存 | 新实例从镜像缓存起步 |

初始化助手将四个本地目录分别绑定挂载到工程根目录下的同名位置。依赖安装和构建仍在常规路径
读写，生成文件不进入草稿快照。不要把源码放入这些目录，也不要用 `rm -rf` 清理整个挂载点。
这样会先删除其中的文件，再因挂载点忙而无法移除目录。清理测试产物时只处理已确认的目录内容。

旧卷首次使用新布局时，助手将非空或属主非 root 的同名目录整体移到卷内
`/mnt/agentos/draft/previous-<目录名>-<随机标识>`。备份位于源码树之外，不会被装回本地盘、
打入源码包或在重挂时自动删除。备份随开发卷退役一起清理，若需留存，退役前另行备份。
空的 root 占位目录通过权限检查后可复用。同名文件或链接会使初始化失败，需先核对内容和归属。

### 依赖准备

1. 创建或重建开发沙箱时，平台以 `agent` 身份在本地临时目录执行
   `deno install --cached-only --frozen`，仅读取工程的依赖配置，不改写卷上的锁文件。
2. 助手对根目录下的 `package.json`、`deno.json`、`deno.jsonc`、`deno.lock` 和 `.npmrc`
   中存在的文件计算摘要。成功安装后，摘要写入本地 `node_modules/.agentos-dependencies`。
   摘要匹配且 `node_modules/.deno` 存在时可复用安装结果。
3. 清单发生变化或缺少安装标记、`node_modules/.deno` 目录时，下一次应用 Bash 执行前按沙箱出网策略尝试
   `deno install --frozen`。禁用互联网且无放行目标时仍加 `--cached-only`。
   若清单不可读或安装失败，Bash 会提示依赖未就绪，仍继续执行原命令。
   联网安装返回错误后，相同清单在 60 秒内跳过自动重试，修改清单即可立即重试。
   按诊断检查清单和锁文件，或补齐镜像缓存。
   预览构建始终从保存的源码重新安装依赖。

### 计算资源和数据的生命周期

- 第一次操作工程时创建卷和沙箱。仅查询草稿信息、思考或等待用户答复不占用工具租约。
  工具执行期间持有 90 秒租约，每 20 秒续租。失租或命令结果不明时，下次操作先隔离旧实例。
- 空闲暂停时间沿用 `AGENTOS_SANDBOX_IDLE_PAUSE_SECONDS`。暂停后可以恢复原实例。
  实例已不存在时，新实例挂载原卷。控制面超时或返回未识别的冲突时，保留原记录并停止操作。
- 会话归档或删除后保留草稿和卷。发布、外部保存覆盖干净草稿、删除开发分支或整个应用会退役对应开发卷。
  构建 Worker 在事务提交后异步清理，卸载失败时保留登记并重试。
- 开发卷按草稿分配，独立于普通会话沙箱计数。容量规划时应计入长期保留的草稿卷及旧目录备份、
  并发开发、构建和验收实例，在 Cube 和存储端分配相应配额。
- 内置 `verification` 在草稿已保存且没有未保存改动时使用独立 Cube 实例。
  它按工程版本恢复只读源码副本，以 `agent-ro` 读取源码、运行前台检查，依赖和构建产物
  只写入该实例的本地盘。先执行 `deno task check`，需要打包时用
  `deno task build --configLoader native`，避免 Vite 向只读源码目录写入临时配置文件。
  开发与预览构建仍使用 `deno task build`。验收结束后释放实例。

## 1. 准备独立的存储

| 资源 | 用途和权限 |
| --- | --- |
| AgentOS 业务桶 | 继续由 `AGENTOS_MINIO_*` 配置，用于已保存的源码包、构建产物等业务对象。 |
| JuiceFS 专用 MinIO 桶 | 存放卷的数据块。使用独立桶和专用身份，授予所需的列举、读写和删除权限。 |
| JuiceFS 元数据服务 | 使用独立数据库和账号，存放目录树、权限、数据块映射和存储配置。 |

可复用 MinIO 集群，但两个桶要分开。禁止从桶中直接修改 JuiceFS 数据块，也不要套用
业务对象的过期清理策略。为元数据和数据块制定配套的备份与恢复方案，单独恢复桶无法还原目录树。

由存储管理员在能访问元数据服务及 MinIO 的受控环境中初始化一次。
对于已有文件系统，先核对元数据地址、文件系统名和桶，跳过格式化。
下例只用于新文件系统。通过部署端密钥管理安全注入 `META_PASSWORD`、`ACCESS_KEY`
和 `SECRET_KEY`，将 `META_URL` 设为不含密码的元数据连接地址。

```bash
juicefs format --storage minio --bucket 'https://<MinIO 主机及端口>/<JuiceFS 专用桶>' \
  "$META_URL" cube-volumes
```

元数据地址、密码和专用桶密钥都由部署端管理。不要写入 AgentOS 的 `.env`、
沙箱模板、会话环境、仓库或日志。格式化时提供的对象存储凭据由 JuiceFS 在元数据中管理。

## 2. 在 CubeMaster 和每台 Cubelet 上启用插件

按所部署版本的 [CubeSandbox JuiceFS 插件示例][plugin] 操作。
CubeMaster 负责创建和删除卷，Cubelet 负责挂载和卸载，每个组件都要能访问同一套
元数据和专用桶。容器化部署时把依赖和插件装入实际运行组件的镜像，向组件开放
`/dev/fuse` 和必要的挂载权限。不要把这些权限开放给应用进程。

在上游 `examples/volume/juicefs` 目录执行下列命令可检查依赖。还需确认系统提供
`flock`、`mountpoint` 和 `umount`，以及支持 `juicefs umount --flush` 的客户端。

```bash
./install-deps.sh --all --check-only
```

宿主机首次安装时，缺少 JuiceFS、FUSE 或 jq 可用上游 `sudo ./install-deps.sh --all`
安装。将脚本和配置放到 Cube 升级不会覆盖的目录。以下安装命令只适用于首次部署。

```bash
DIR=/usr/local/lib/cube-volume-plugins/juicefs
sudo install -d -m 0755 "$DIR"
sudo install -m 0755 cube-volume-juicefs.sh "$DIR/cube-volume-juicefs"
sudo install -o root -m 0600 volume-juicefs.conf.example "$DIR/volume-juicefs.conf"
```

通过安全配置分发替换各节点的 `volume-juicefs.conf` 示例值，确保由 root 持有且权限为
`0600`。`META_URL`、`META_PASSWORD` 与格式化时一致。`CACHE_DIR` 和 `CACHE_SIZE`
按各节点磁盘容量分配，大小单位为 MiB。**保持 `MOUNT_OPTS=''`，禁止启用
`--writeback`**，避免缓存盘丢失时尚未上传的数据一起丢失。

在每台 CubeMaster 的 `conf.yaml` 中将下面的条目合并到已有 `volume_plugins` 列表。
保留其他驱动及其顺序。

```yaml
volume_plugins:
  - name: juicefs
    type: binary
    binary_path: /usr/local/lib/cube-volume-plugins/juicefs/cube-volume-juicefs
```

在每台 Cubelet 的 `config/config.toml` 中追加同名插件。

```toml
[[plugins."io.cubelet.internal.v1.storage".volume_plugins]]
  name = "juicefs"
  type = "binary"
  binary_path = "/usr/local/lib/cube-volume-plugins/juicefs/cube-volume-juicefs"
```

按集群变更流程重启 CubeMaster 和 Cubelet。CubeMaster 首次管理卷时会挂载文件系统根目录，
默认位于 `/run/cube-volume-juicefs/admin`。Cubelet 仅将 `volumes/<卷 ID>` 子目录交给沙箱。
沙箱内由 virtiofs 转挂，`/proc/self/mountinfo` 中应有目标为 `/mnt/agentos`、
挂载选项含 `rw` 的独立条目。模板不要预挂载卷内子目录。初始化后，卷下只允许助手创建的
四个受控绑定挂载，助手会核对挂载位置、读写选项以及本地源目录和目标的设备号与 inode。

## 3. 配置 AgentOS 并升级数据库

项目固定使用 `cubesandbox==0.8.0`，开通卷时显式选择 `driver="juicefs"`。
确认 CubeAPI、CubeMaster 和 Cubelet 均支持该接口与插件，且集群鉴权允许管理沙箱和卷。
AgentOS 沿用现有配置，无需新增 JuiceFS 配置项。

为该部署隔离 Cube 的卷和沙箱管理权限。业务卷名称为 `agentos-<工作区 UUID 的 32 位十六进制值>`。
Cube 将显式名称用作卷 ID，集群内唯一。删除后名称可被再次使用，公开 SDK 查询卷时无法核对驱动。
请保留 `agentos-` 命名空间，禁止手工同名重建卷或让测试环境使用生产库副本连接同一集群。

- 设定 `AGENTOS_SANDBOX_DRIVER=cube`、`AGENTOS_SANDBOX_DEPLOYMENT_TAG`
  和 `AGENTOS_SANDBOX_ALLOW_INTERNET`。host 驱动不支持应用开发卷。
- 首次启用独立验收前，请统一更新同一部署标签下的 API 和沙箱看护进程。
  旧版看护进程无法识别正在验收的临时实例，可能提前回收这些实例。
- 核对 `AGENTOS_CUBE_API_URL`、按需提供的 `AGENTOS_CUBE_API_KEY` 和
  `AGENTOS_CUBE_TEMPLATE_ID`。优先使用 HTTPS。模板须提供 Python 3.8 及以上版本、`agent`
  和 `agent-ro` 等[项目模板](../deploy/cube-template/README.md)要求的运行环境。
- 确认后端能够经 CubeProxy 访问沙箱数据面。使用代理节点直连时核对
  `AGENTOS_CUBE_PROXY_NODE_IP`、`AGENTOS_CUBE_PROXY_PORT_HTTP` 和 `AGENTOS_CUBE_SANDBOX_DOMAIN`。
  另行核对 `AGENTOS_MINIO_BUCKET` 指向 AgentOS 业务桶。

### 检查应用开发模板及卷权限

对当前部署和准备切换的 Cube 镜像核对以下条件。仓库模板的构建脚本已创建运行用户及工具目录，
使用自定义基础镜像或复用已有账号时尤其要检查权限。

- `agent` 与 `agent-ro` 是不同的非 root 用户，两者主组均不能为 root。
  `agent-ro` 不属于 `agent` 的主组。模板升级时保留既有 UID 和 GID。
- `/opt` 和 `/opt/agentos` 是 root 持有的真实目录，组和其他用户均无写权限。
  两个运行用户可访问 `/opt/agentos` 下的只读脚本和保护清单。
- Cube 能以管理身份在新沙箱中执行固定助手，并允许助手清空附加组、降权和读取
  `/proc` 中的挂载与进程信息。助手不会改动镜像内用户的登录脚本。
- 镜像须提供可执行的 `/usr/bin/mount` 和 `/usr/bin/chown`。
  只有受信的初始化助手需要在沙箱挂载命名空间内
  执行 `/usr/bin/mount --bind` 的权限。不要给 `agent` 或 `agent-ro` 授予挂载权限。
  为沙箱本地可写层预留依赖、构建产物和缓存所需空间。
- 卷支持 POSIX 属主、组、权限和粘滞位，支持单文件同步和同目录原子替换。
  工程根和保护文件的父目录由 root 持有，组为 `agent` 的主组，权限为 `1775`。
  平台文件为只读的 `0444`，普通源码默认 `0644`。保留这些权限，避免递归更改属主。
- 新卷可包含 JuiceFS 暴露的只读系统文件 `.accesslog`、`.config`（均为 `0400`）和
  `.stats`（`0444`）。助手只检查它们的类型、root 属主和权限，不读取文件内容。
  除这些文件、`lost+found` 和中断初始化留下的临时目录外，首次初始化要求卷为空。

### 升级业务数据库

已有库升级前，暂停 API 和后台进程，备份数据库并核对目标库。先用
`uv run alembic current` 和 `uv run alembic heads` 确认版本与迁移链。确认后执行
`uv run alembic upgrade head`，再用 `uv run alembic current` 确认已包含以下迁移。

- [`0021_application_workspaces`](../alembic/versions/0021_application_workspaces.py)
  登记工作区、实例和卷的关联，卷在首次使用时开通。
- [`0022_application_runtime`](../alembic/versions/0022_application_runtime.py)
  保留历史镜像字段并允许新模板留空。构建由 Worker 认领时记录 `runtime_template_ref`。
  升级不会重写历史构建指纹、模板版本或草稿源码。全新空库按项目启动流程初始化。

从 0022 降到 0021 时，为新模板补入最近认领构建所选的运行镜像，缺失时使用
`AGENTOS_CUBE_TEMPLATE_ID`，并按旧格式重算新构建的指纹。旧版代码依赖原镜像和初始化脚本，
降级前需确认对应镜像仍可运行。继续降到 0020 会删除工作区登记表。请先保存未提交的工作，
记录资源归属和待清理项，妥善处置外部资源。数据库降级不会代为清理 Cube 资源。

## 4. 联调和验收

在 AgentOS 仓库根目录、使用目标部署对应的项目配置运行。默认只读检查会访问真实服务。

```bash
uv run python -m scripts.check_application_juicefs
```

该命令读取 Cube 控制面沙箱清单，并用 `bucket_exists` 检查业务桶，缺桶时不会建桶。
成功仅说明这两项探测通过。专用桶和 JuiceFS 元数据对 AgentOS 不可见，须由部署端核实。

确认允许临时使用集群资源后，显式加上 `--smoke-test`。

```bash
uv run python -m scripts.check_application_juicefs --smoke-test
```

脚本打印本次随机标识 `agentos-check-<随机值>`，严格新建同名 JuiceFS 卷。
两个沙箱都先验证读写挂载。第一个沙箱以
`agent` 身份在卷内专用目录写入随机短文件并销毁。脚本核对原卷后，创建第二个沙箱挂载同一卷，
逐字节比对读回内容，然后清理第二个沙箱和测试卷。同名冲突或回执不明确时，脚本不会接管或删除该卷。
业务桶检查与卷验证相互独立，任一检查或清理失败都会返回非零退出码。

验证通过说明本次跨沙箱读写成功。两次调度可能在同一节点，跨节点故障恢复和备份恢复仍需单独演练。
自检和新建的应用实例都使用当前 `AGENTOS_CUBE_TEMPLATE_ID`。兼容的开发实例会复用。
原实例被回收或平台确认它使用不支持本地挂载的旧助手时，下次操作工程会用当前镜像重挂原卷，
保留编辑序号和未保存的源码。无法核实实例状态时会停止操作。
切换前请确认新旧镜像中 `agent` 和 `agent-ro` 的 UID、
GID 保持一致，并用代表性历史工程验证受保护文件、依赖安装、预览构建和重挂后的编辑权限。
自检只验证卷的基础读写。启动新版进程后，在测试应用中新建嵌套文件并重新读取，
确认搜索可定位该文件，模板保护文件不可覆盖，再调用 `application_save_draft`，
核对变更清单、构建编号和构建结果。此步同时检查草稿登记、模板权限和业务桶写入。

在初始化完成的测试开发沙箱中运行以下只读检查。四行应分别显示对应目录的 `OK`，
确认工程路径与本地路径实际指向同一目录。基础卷自检不会执行这项检查。

```bash
for name in node_modules dist .vite .deno; do
  if test "/workspace/application/$name" -ef "/workspace/generated/$name"; then
    printf '%s OK\n' "$name"
  else
    printf '%s 挂载不符\n' "$name"
  fi
done
```

最后用两个仅供验收的应用检查多标签页恢复。在各自开发会话向同一个相对路径写入不同内容，
暂不保存。确认两个草稿的 `has_unsaved_changes` 都为真，让其中一个实例空闲暂停，
在受控测试环境中仅回收另一个计算实例并保留卷。分别读取该文件，确认内容各自保留，
且已保存的编辑序号没有变化。再分别保存，核对两个构建的草稿 ID 和源码内容。

## 5. 排障

| 现象 | 处理 |
| --- | --- |
| 业务桶缺失或访问失败 | 核对 `AGENTOS_MINIO_*`、TLS、桶名和查询权限。不要将业务桶改指向卷数据桶。 |
| 控制面可用，开卷失败 | 先查 CubeMaster 的插件注册、可执行权限和元数据连通性，查看 `/var/log/cube-volume-juicefs/admin.log`。 |
| 挂载失败或仅部分节点失败 | 逐台核对 Cubelet 插件、FUSE、缓存空间和专用桶访问权限，查看 `/var/log/cube-volume-juicefs/<卷 ID>.log`。 |
| 沙箱已创建，读写失败 | 检查 CubeProxy 路由、模板用户和 `/mnt/agentos` 读写挂载。应用初始化还会核对 `draft/version`、保护文件和目录权限。 |
| 生成目录挂载失败 | 检查沙箱内 `/usr/bin/mount`、初始化助手的挂载权限以及卷内有无异常的挂载、同名文件或链接。不要手工将挂载点改为符号链接。 |
| 依赖准备失败 | 核对锁文件与清单、Deno 缓存、出网策略及沙箱本地可用空间。先修正原因，再通过 Bash 或平台构建验证。 |
| 已初始化的原卷找不到 | 停止该草稿写入，核对 Cube 集群、登记记录和元数据备份。不要手工创建同名空卷或删除版本标记。 |
| 自检中断、超时或删除卷报 409 | 保留本次随机标识，核实卷创建记录和沙箱的 `agentos-juicefs-check` 标签。 |

手工清理时先销毁确认属于本次自检的沙箱，确认卸载后再删除本次新建的测试卷。归属不明时停止清理。
排障时仅共享必要的错误类型、发生阶段和自检标识。不要转发原始响应、连接串、令牌或配置文件。

[plugin]: https://github.com/TencentCloud/CubeSandbox/tree/master/examples/volume/juicefs
