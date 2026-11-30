# CubeSandbox 模板

在官方 `sandbox-code` 镜像上增加：

- 运行身份 `agent`（1000）与 `agent-ro`（1001）；
- `/workspace`（归 agent）、`/var/lib/agentos/cmd` 与 `/opt/agentos/skills`（归 root）；
- 命令助手 `/usr/local/bin/agentos-cmd`，复制自 `harness/adapters/sandbox/helper/agentos_cmd.py`；
- git、ripgrep、python3（3.8+），缺了就补装。

镜像里不放任何密钥，也不放 AgentOS 的其他代码。

## 构建与推送

先选定基础镜像的固定 tag（不用 latest），并查它的默认用户：

```bash
docker inspect -f '{{.Config.User}}' cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:<tag>
```

输出不是空也不是 `root` 时，构建加上 `--build-arg RUNTIME_USER=<该用户>`。

在仓库根目录构建，上下文是命令助手所在目录：

```bash
docker build \
  -f deploy/cube-template/Dockerfile \
  --build-arg BASE_IMAGE=cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/sandbox-code:<tag> \
  -t <镜像仓库>/agentos-sandbox:<版本> \
  harness/adapters/sandbox/helper

docker push <镜像仓库>/agentos-sandbox:<版本>
```

基础镜像已有 uid 1000 或 1001 的其他用户时构建会失败，用 `--build-arg AGENT_UID=…`、`--build-arg AGENT_RO_UID=…` 另选 uid。

## 注册模板

```bash
cubemastercli tpl create-from-image \
  --image <镜像仓库>/agentos-sandbox:<版本> \
  --writable-layer-size <按工作区大小定> \
  --expose-port 49999 --expose-port 49983 --probe 49999
```

得到的 template_id 写入 `AGENTOS_CUBE_TEMPLATE_ID`。

## 升级

改了 `agentos_cmd.py` 就重新构建、注册新模板并更新 `AGENTOS_CUBE_TEMPLATE_ID`。助手输出里的协议主版本 `v` 与后端不一致时，驱动直接报模板过期，不做兼容。
