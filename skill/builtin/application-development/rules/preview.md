# 增量预览

根据当前草稿的 `runtime_sdk_version` 和已有工程决定使用哪些能力。

| SDK 包 | 开发预览 |
| --- | --- |
| 1.0.0 | 无增量动画，保持原入口。 |
| 1.0.1、1.1.0 | 支持区域标记。1.0.1 包的握手版本是 1.1.0。 |
| 1.2.0 | 内置多光标动画和向下跟随滚动，业务代码无需再次初始化 CursorCrew。 |

## 标记可独立展示的区域

```tsx
<main data-agentos-preview-view="dashboard">
  <section data-agentos-preview-id="summary" data-agentos-preview-revision="2">
    <Summary />
  </section>
  <section data-agentos-preview-id="results" data-agentos-preview-revision="1">
    <Results />
  </section>
</main>
```

- DOM 中仅保留一个视图根。单页沿用模板原有视图 ID。根本身不标为区域。
- 标题、筛选、图表、表格等区域之间不要嵌套。每个视图最多 64 个区域。
  ID 用 1 至 64 个英文字母、数字、下划线、点或连字符，在同一视图内唯一且稳定。
- 新增区域从版本 1 开始。改动文案、结构、样式或交互时保留 ID，只递增受影响区域的版本。
  加载、筛选和数据刷新保持版本不变。异步内容首屏保留带标记的容器。

## 验证

长页面沿用模板的滚动视口，检查新增内容、末项可达和动画结束后的交互。
动画受宿主、系统减少动态效果设置和目标可见性影响。1.2.0 可跳过含敏感输入框、
画布等不适合复制的区域。以最终内容和交互为准，正式应用不播放开发动画。
