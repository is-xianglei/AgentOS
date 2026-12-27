# 应用开发预览的增量光标动画

## 1. 产品行为

开发预览切换到同一草稿的新构建后，SDK 1.2.0 使用同一组 6 个光标绘制新增和修改的区域。
光标会画出框架、输入文字、放置图片和 SVG。未变区域立即显示，删除的区域随构建切换消失。
绘制到下方内容时，应用视口自动向下滚动。用户主动滚动或开始交互时，本轮动画立即结束。

例如，第二轮给订单页增加趋势图并修改标题，光标会绘制趋势图、输入新标题。
筛选栏和订单列表保持可见。第三轮只刷新订单数据时，页面直接显示。

| 操作 | 预览行为 |
| --- | --- |
| 创建后加载默认模板 | 显示脚手架。脚手架提供有效的空区域清单 |
| 从脚手架切换到第一份生成界面 | 已标记业务区域按新增处理，包含主视口下方的区域 |
| 连续修改草稿 | 比较当前工作台最后成功激活的构建与新构建，合并期间未展示的构建 |
| 只删区域、只更新数据或界面描述未变 | 直接显示 |
| 候选构建失败或确认被拒绝 | 保留当前预览 |
| 手动刷新、首次打开已有草稿、切换草稿、打开正式版 | 静默显示。成功加载的开发预览可用作之后的比较基线 |
| 首个生成版本到达时没有可用的历史 iframe | 静默显示并建立基线。即使候选的编辑序号较小也适用 |
| 面板折起、切到聊天或流程图、标签页后台、减少动态效果 | 静默切换并建立基线，返回时不补播 |

每次成功切换仍会加载完整构建并重新挂载应用 React 树。当前的滚动、焦点、表单输入和组件状态按应用现有行为处理。若产品以后要求它们跨构建延续，应单独定义状态保存与恢复契约。

## 2. 代码落点

| 所属项目 | 文件 | 职责 |
| --- | --- | --- |
| Console | `src/features/platform/applications/application-preview-pane.tsx` | 管理候选确认、可见性、播放与取消 |
| Console | `src/features/platform/applications/preview-animation.ts`、`preview-transition.ts` | 校验区域清单、比较构建差异、准备播放计划 |
| Console | `src/features/platform/applications/application-runtime.ts` | 在现有 MessagePort 上分发动画消息 |
| AgentOS | `deploy/cube-template/frontend-template/src/main.tsx` | 报告首屏提交，提供应用主滚动视口 |
| AgentOS | `deploy/cube-template/application-runtime-sdk/1.2.0/preview-animation.ts` | 校验 DOM、创建绘制副本、启动 CursorCrew、跟随光标并清理 |
| AgentOS | `harness/domain/prompts/application.py` | 指导生成应用声明稳定区域标识和变化版本 |
| AgentOS | `application/runtime_versions.py` | 将已登记的 SDK 包版本映射到安装目录和握手版本 |

## 3. 区域声明与差异算法

应用源码使用普通 DOM 属性声明区域。脚手架入口已经包含预览控制器，生成的业务代码只需要写属性。

```tsx
<main data-agentos-preview-view="orders">
  <h1 data-agentos-preview-id="orders.title" data-agentos-preview-revision="2">
    本周订单
  </h1>
  <section data-agentos-preview-id="orders.filters" data-agentos-preview-revision="1">
    <OrderFilters />
  </section>
  <section data-agentos-preview-id="orders.trend" data-agentos-preview-revision="1">
    <OrderTrend />
  </section>
</main>
```

- `view` 是当前页面的稳定标识。同一个单页应用可以用 `main`。多个路由用源码中的逻辑视图名，例如 `orders`、`order-detail`。视图名与区域 ID 使用固定语义，避免依赖带票据的 URL、对象 ID、数组下标或构建 ID。
- 区域 ID 在同一视图唯一。改文案、视觉样式或实现时保留 ID。只有业务区域被替换为不同职责时才换 ID。区域按功能拆分，例如标题、筛选栏、图表和表格。可动画区域避免互相嵌套，结构容器可省略标记。
- `revision` 是应用源码中的正整数，新增从 `1` 开始。静态文案、界面结构、区域样式、组件表现或显式布局调整变化时递增该区域版本。共享 CSS 修改要同步更新真正被影响的区域。如果新增图表把表格自然挤到下一行，表格的版本保持原值。
- 业务数据、过滤结果、加载状态、响应式断点和动效临时样式不参与版本计算。动态表格或图表在首屏挂载稳定的外层壳，数据就绪后更新内部。
- SDK 在收到请求时读取当前视图下的声明。清单只携带视图名和 `{ id, revision }`。重复 ID、区域嵌套、非法版本、过量或缺失视图声明导致该清单不可用。脚手架应明确提供合法视图和空区域数组。

同一工作台实例只比较同一个工作区、应用、草稿和开发会话内的两个已绑定帧。前一帧取当前 `visible`，后一帧取即将切入的构建。两帧清单必须有效且视图名相同。

| 上一帧 | 候选帧 | 处理 |
| --- | --- | --- |
| 无该 ID | 有该 ID | 加入局部揭示计划 |
| 同 ID，版本不同 | 有该 ID | 加入修改计划，协议标记为 `highlight`，新版 SDK 对修改内容重新绘制 |
| 同 ID，版本相同 | 有该 ID | 正常显示 |
| 有该 ID | 无该 ID | 随切换消失 |

对版本做等值比较。构建编辑序号跳跃时仍直接比较两个清单。候选页按 DOM 顺序返回可参与绘制的区域。SDK 复核区域，CursorCrew 按空间位置和父子依赖分配任务。区域未登记或版本忘记递增时会漏播，应用仍然正常展示。因此验收要覆盖 Agent 是否能稳定保留 ID，以及只给变化区块更新版本。

## 4. 候选切换和端口协议

Console 现有逻辑会保留上一帧，隐藏候选 iframe，分别等待 SDK 握手和 React 首屏提交，再请求服务端确认。动画作为这个切换过程的可选步骤。

```mermaid
sequenceDiagram
    participant A as 当前 iframe
    participant C as Console
    participant B as 候选 iframe
    participant S as AgentOS
    B-->>C: SDK 握手与首屏就绪
    par 获取上一帧清单
        C->>A: preview:describe
        A-->>C: 区域清单
    and 获取候选清单
        C->>B: preview:describe
        B-->>C: 区域清单
    end
    opt 可见且有有效差异
        C->>B: preview:prepare
        B-->>C: 已准备
    end
    C->>S: 确认候选构建
    alt 服务器确认构建已激活
        S-->>C: active_build_id
        C->>C: 切换可见帧和 RuntimeHost
        C->>B: preview:play
    else 候选已失效或确认失败
        C->>B: 取消并关闭候选帧
    end
```

1. 候选满足两个就绪条件后进入单次确认任务。确认任务关联候选对象和 `pageInstanceId`，校验工作台仍有效、帧仍在集合中、候选仍是目标构建、当前基线仍是原来的 `visible`。每次异步回复都重新校验。轮询使用自己的 `generation`，动画无需随普通轮询失效。
2. 仅在开发预览可见且前后两帧都声明支持动画时请求清单。两个清单请求并行。最多用 **150 ms** 收集清单、生成计划并完成准备。达到期限时取消未完成的准备，接着走现有确认流程。准备阶段可以给候选中的新增和修改区域设置临时遮罩，候选整体仍保持隐藏和不可交互。
3. 服务端确认返回的 `active_build_id` 与候选相符之后，沿用工作台现有切换提交。React 提交可见帧后再次核对当前可见帧、页面实例及显示状态，再发送播放消息。若计划已过期、面板被隐藏或候选被替换，发送取消并静默展示。准备失败和动画失败只影响视觉呈现，进入确认接口的 `success` 仍依据页面就绪和运行 SDK。
4. 每个 `buildId` 在当前工作台实例至多产生一次播放机会。工作台记录已激活的构建，并在首次切换时消耗该机会。重复轮询、重连、手动刷新和迟到回复无从补播。候选失败时清理候选及其计划，保留当前帧作为下次比较基线。

如果另一个开发会话先确认了新构建，本工作台轮询可能直接拿到新的 `active_build_id`。只要工作台已有同草稿的可比帧，并确认该目标仍是当前激活构建，就按同样规则为这次自动切换准备动画，沿用现有流程直接切入。手动刷新和首次进入始终静默。

沿用握手后的专用 MessagePort。全局窗口消息继续用于现有就绪通知。所有动画消息使用独立的 `kind`，保持其与现有业务 RPC、页面命令和运行时授权相互独立。

| 消息 | 方向 | 载荷 |
| --- | --- | --- |
| `preview:hello` | iframe → Console | `animationVersion: 1`，确认已接入播放器 |
| `preview:describe` / `preview:manifest` | 往返 | 同一 `requestId`，回复带 `view` 与 `regions` |
| `preview:prepare` / `preview:prepared` | 往返 | `planId`、目标 `view` 和 `{ id, revision, effect }`。回复带 `planId` 和实际选中的 `targetIds` |
| `preview:play` / `preview:cancel` | Console → iframe | `planId`，允许同一计划幂等取消 |
| `preview:finished` | iframe → Console | `planId` 和完成、跳过或取消状态，供清理及调试 |

消息继续带主协议版本。帧身份由端口建立时绑定的 `buildId` 和 `pageInstanceId` 提供。宿主只接收该端口等待中的回复，SDK 只接受当前有效的计划且按原计划校验区域版本。区域清单和待选目标最多各 64 个，预览消息大小上限 16 KiB。标识长度上限 64 字符，允许英文字母、数字、点、下划线和连字符。播放器把区域 ID 作为映射键使用。协议载荷只传控制元数据，页面业务数据仍走既有运行时 API。

## 5. iframe 内的播放器

- 准备阶段校验区域标识、版本、可见性和滚动范围。保留原节点和布局，临时将待绘制区域
  设为透明。宿主用 150 ms 收集清单和准备回执。SDK 等待播放指令、实际播放各有 60 秒保护。
- 收到 `preview:play` 后重新确认节点身份和版本，将仍然有效的区域复制到同一个
  `inert`、`aria-hidden` 且不接收指针事件的浮层。CursorCrew 只在副本中拆分文字。
  含密码、文件输入框、可执行内容、嵌入文档等不适合复制的区域直接显示原内容。
- 单次调用 `assemble`。设置 6 个光标、自然时长、1.5 倍速、自动打字、显示姓名与动作、
  开启自动播放和清理，并遵循系统减少动态效果偏好。`maxTasks: 250` 用于合并细小的嵌套任务，
  与协议允许的 64 个区域分别计算。
- 优先滚动模板的 `#application-scroll-viewport`，没有该容器时滚动 iframe 文档。活动光标
  接近视口高度的 82% 时平滑向下跟随。较大的外框先绘制时，兼顾上方待输入的文字。
  页面副本和光标层同步平移。横向滚动、内嵌表格的独立滚动及外层工作台均由用户控制。
- 点击、键盘交互、焦点变化、手动滚动、调整窗口大小、切入后台、减少动态效果、目标被替换、
  主机取消和 SDK 断开时终止绘制。结束后保留当前滚动位置，清除副本、遮罩、光标和监听器。

## 6. 版本与验证

先更新 Console，避免旧版宿主拒收超过 4 个目标的准备回执。后端随工程模板
`react-vite 1.2.3` 分发 SDK `1.2.0`，主协议和动画子协议保持版本 `1`。
仍使用已锁定的 `@bokijonovm/cursorcrew@0.1.2`。
运行镜像已经具备相应依赖缓存时，无需为这次 SDK 改动重建 Cube 镜像。
已有草稿继续使用绑定版本，显式升级工程模板并重新构建后才使用新版 SDK。
详见[升级模板](../deploy/cube-template/README.md#升级模板)。

可在[本地调试台](preview-animation-lab.html)体验长页效果。默认「CursorCrew 完整版」针对静态整页，
正式 SDK 只绘制本次计划中的变化区域。调试台手动滚动可继续看动画，正式 SDK 会结束本轮并交还操作。

- 在安装工程模板依赖和 Chrome 的环境中，运行
  `uv run pytest tests/test_application_preview_animation.py tests/test_application_preview_template.py`，
  检查跨屏内容绘制、滚动接管、减少动态效果、清理和打包契约。
- 在 Console 仓库运行 `node --test tests/application-preview-animation.test.mjs`，
  检查增量计划、区域上限、异常回执及取消。
- 验收时在桌面与窄屏预览中连续修改同一草稿，核对新增、修改、未变区域和手动中断，
  确认滚动后文字与绘制框对齐、原表单仍可操作、生产模式没有预览动画。
