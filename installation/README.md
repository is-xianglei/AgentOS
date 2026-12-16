# 首次安装

当前 MVP 在用户表为空时创建平台管理员和「示例工作区」。管理员同时拥有该工作区的 Admin 角色。
密码由密码学安全随机数生成，只在首次创建成功后输出一次。后续启动检测到已有用户时跳过初始化。

初始管理员邮箱和用户名可通过 `AGENTOS_BOOTSTRAP_ADMIN_EMAIL` 与
`AGENTOS_BOOTSTRAP_ADMIN_USERNAME` 配置。启动日志会包含首次生成的初始密码，管理员登录后应立即修改。

后续示例工作区内容包待实现：

- TODO 本体结构与数据映射
- TODO 示例数据集和数据
- TODO 数据集 Pipeline
- TODO Agent 与 Skill
- TODO MCP 配置模板
- TODO Team 定义
- TODO Workflow
