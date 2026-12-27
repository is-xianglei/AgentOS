# 导航、布局与排版

页面先安排主标题、筛选与主内容的阅读顺序，再决定是否引入侧栏、分栏和折叠。
用容器宽度适配工坊窄预览。可收缩的内容列设置 `min-w-0`，只有预期溢出的局部区域允许横向滚动。

## 滚动边界

页面使用入口提供的 `#application-scroll-viewport`。保留 `html`、`body`、`#root` 的尺寸和裁剪，
不要改为文档滚动。切换视图需要回顶时用
`document.getElementById("application-scroll-viewport")?.scrollTo({ top: 0 })`，
避免使用 `window.scrollTo` 或读取 `window.scrollY`。

独立区域使用 `@/components/ui/scroll-area.tsx`。下面的列表在固定标题下滚动，横向内容按需溢出。
给纵向滚动的父级分配高度，弹性布局沿途设置 `min-h-0`，宽内容所在列设置 `min-w-0`。
局部定位、读取进度用 `viewportRef` 或 `viewportProps.onScroll`，外层 `ref` 指向布局容器。

```tsx
<>
  <section className="flex h-80 min-h-0 min-w-0 flex-col">
    <h2>操作记录</h2>
    <ScrollArea className="flex-1" viewportProps={{ role: "region", "aria-label": "操作记录" }}>
      <ol className="flex flex-col gap-2 pe-3">{records}</ol>
    </ScrollArea>
  </section>
  <ScrollArea className="w-full" contentClassName="w-max pb-3">
    <div className="flex gap-3">{previews}</div>
  </ScrollArea>
</>
```

同一块内容只保留一个滚动视口。给 `Table` 传 `containerClassName="max-h-96"`，
给 `CodeBlockContent` 传 `className="max-h-72"`。不要给它们或 `TabsList`、`SidebarContent`、
`ResizablePanel`、`MessageScrollerViewport` 额外套滚动容器。局部溢出时确认横向滑块只出现在目标区域。

## 导航与视图

| 模块 | 结构与用法 |
| --- | --- |
| `breadcrumb` | `BreadcrumbList` 放在 `Breadcrumb` 内。各级用 `BreadcrumbItem` 包含 `BreadcrumbLink`，级间放 `BreadcrumbSeparator`，末级使用 `BreadcrumbPage` 标记当前位置。 |
| `menubar` | `Menubar` 适合文件、编辑等成组命令。每个 `MenubarMenu` 包含 `MenubarTrigger` 与 `MenubarContent`，用 `MenubarGroup` 组织 `MenubarItem`，通过 `onClick` 处理动作。 |
| `navigation-menu` | 站点导航用 `NavigationMenu`、`NavigationMenuList` 和 `NavigationMenuItem`。直达目标用 `NavigationMenuLink href`，当前页设 `active`。展开子导航用 `NavigationMenuTrigger` 与 `NavigationMenuContent`。 |
| `sidebar` | `SidebarProvider` 包含 `Sidebar` 与 `SidebarInset`。菜单用 `SidebarContent` → `SidebarGroup` → `SidebarMenu` → `SidebarMenuItem` → `SidebarMenuButton`，当前项设 `isActive`，主区保留 `SidebarTrigger`。 |
| `tabs` | 同一业务对象的不同视图用 `Tabs`。`TabsTrigger` 必须在 `TabsList` 内，各自的 `value` 与对应 `TabsContent` 一致，给 `Tabs` 设置有效初值。 |
| `pagination` | `Pagination` → `PaginationContent` → `PaginationItem`。用 `PaginationLink isActive` 标记当前页，`PaginationPrevious` 和 `PaginationNext` 用 `text` 指定文案。跨页链接要有有效地址，纯本地切页可在项内使用 `Button`。 |
| `direction` | 双向文字页面用 `DirectionProvider direction="rtl"` 与 DOM 的 `dir="rtl"` 同步，组件内用 `useDirection()` 取方向。优先使用 `ps-*`、`me-*` 等逻辑方向类。 |

## 空间和内容

| 模块 | 结构与用法 |
| --- | --- |
| `accordion` | `AccordionItem` 指定稳定的 `value`，包含 `AccordionTrigger` 和 `AccordionContent`。`Accordion defaultValue={["overview"]}` 使用数组，允许多项展开时加 `multiple`。 |
| `collapsible` | 一个独立折叠区用 `Collapsible` 搭配 `CollapsibleTrigger` 和 `CollapsibleContent`。受控时同步 `open` 和 `onOpenChange`，触发器应当始终可见。 |
| `aspect-ratio` | `AspectRatio ratio={16 / 9}` 给媒体预留固定比例，父容器决定宽度。图片补 `alt`，按裁剪需求选择 `object-cover` 或 `object-contain`。 |
| `carousel` | `CarouselContent` 中每张内容使用 `CarouselItem`。`CarouselPrevious`、`CarouselNext` 放在 `Carousel` 内、内容外。给切换控件预留空间，确保窄屏可见。 |
| `resizable` | `ResizablePanelGroup orientation="horizontal"` 内交替排列 `ResizablePanel` 和 `ResizableHandle`。用 `minSize` 保护可读宽度，百分比写成 `"30%"`，窄屏切换为单栏。 |
| `scroll-area` | 禁止原生滚动条。独立滚动区一律使用 `ScrollArea`，限定可用高度和宽度，弹性布局用 `min-h-0 min-w-0`。组件已含双向滑块，无需追加 `ScrollBar`。 |
| `separator` | 用 `Separator` 分隔并列区块，竖向使用 `orientation="vertical"` 并指定高度。纯装饰分隔可加 `aria-hidden="true"`。 |
| `typography` | 用语义化 `h1` 至 `h3`、`p`、`ul`、`blockquote` 和 `code` 编排内容，保持标题层级连续。正文控制行宽，辅助信息用 `text-muted-foreground`。见 [排版示例](../examples/typography.tsx)。 |

切换视图时让键盘操作和可见面板都由 `Tabs` 维护。以下片段中的两个面板分别展示对应的业务内容。

```tsx
<Tabs defaultValue="overview">
  <TabsList aria-label="项目详情">
    <TabsTrigger value="overview">概览</TabsTrigger>
    <TabsTrigger value="history">变更记录</TabsTrigger>
  </TabsList>
  <TabsContent value="overview">{overview}</TabsContent>
  <TabsContent value="history">{history}</TabsContent>
</Tabs>
```
