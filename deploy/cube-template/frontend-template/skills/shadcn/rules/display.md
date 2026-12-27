# 展示、表格、图表与反馈

先区分读取中、读取成功但无记录、权限不足和读取失败。仅在当前请求完成后更新对应视图，
切换筛选时避免旧请求覆盖新结果。空值、零值与尚未加载是不同状态。

## 容器与数据

| 模块 | 结构与用法 |
| --- | --- |
| `card` | `Card` 承载一组紧密相关的信息。`CardHeader` 内放 `CardTitle`、`CardDescription` 和可选的 `CardAction`，正文进 `CardContent`，底部操作用 `CardFooter`。 |
| `item` | 非表格的对象列表用 `ItemGroup`，每个 `Item` 组合 `ItemMedia`、`ItemContent` 和 `ItemActions`。标题和次要信息分别用 `ItemTitle`、`ItemDescription`。 |
| `avatar` | `Avatar` 内始终提供 `AvatarFallback`。有图片时配 `AvatarImage` 和合适的替代文字。多人用 `AvatarGroup`，溢出人数用 `AvatarGroupCount`。 |
| `badge` | 短状态或数量用 `Badge`，普通提示用 `variant="secondary"`，危险状态用 `destructive`。写清状态文字，避免只用颜色传达含义。 |
| `kbd` | `Kbd` 显示单个按键，组合键用 `KbdGroup`。只展示页面确实支持的快捷键，另外实现键盘处理和可点击操作。 |
| `table` | `TableHeader` 与 `TableBody` 内放 `TableRow`，列名用 `TableHead scope="col"`，数据用 `TableCell`。每行用稳定记录 ID 作键。用 `TableCaption` 或 `aria-label` 说明内容。 |
| `data-table` | `Table` 与 `Input`、`Button`、`Pagination` 组合筛选、排序和翻页。排序列更新 `aria-sort`，筛选后重置页码。SDK 已分页时把查询交给服务端，禁止把当前页当作完整集合。 |
| `chart` | `ChartContainer config={config}` 内放 Recharts 图表。`ChartConfig` 键对应 `dataKey`，颜色用 `var(--color-字段名)`。`ChartTooltip` 用 `ChartTooltipContent`。父容器保留可测量高度，并配简短的数值摘要。 |

参照 [数据表格](../examples/data-table.tsx) 和 [仪表盘](../examples/dashboard.tsx)。
图表的字段标识与颜色映射在代码中定义，业务返回的自由文本只作为标签或数值。

## 操作和加载反馈

| 模块 | 结构与用法 |
| --- | --- |
| `skeleton` | 首次加载用 `Skeleton` 预留真实内容的行高和宽度，容器标记 `aria-busy`，加载完成后移除。数据刷新时优先保留已有内容。 |
| `spinner` | 短时间操作使用 `Spinner`，配等待文案。按钮内用 `data-icon="inline-start"`，同时禁用按钮防止重复提交。 |
| `progress` | 有量化进度时用 `Progress value={percent}`。内部已有轨道和指示条，可添加 `ProgressLabel` 和 `ProgressValue`。进度未知时传 `value={null}`。 |
| `empty` | 成功但无记录时用 `Empty`，`EmptyHeader` 内提供 `EmptyTitle`、`EmptyDescription`。可恢复操作放 `EmptyContent`，区分初次使用和筛选无匹配。 |
| `alert` | 需要保留的说明或错误用 `Alert`、`AlertTitle` 和 `AlertDescription`。错误用 `variant="destructive"`，给出明确的恢复方式，避免输出服务端堆栈。 |
| `toast` | 短反馈从 `@/components/ui/toast.tsx` 导入 `toast`，调用 `toast.add({ title: "已保存", type: "success" })`。仅在结果已核实时提示成功。入口已挂载 `Toaster`。 |

筛选无匹配时保留搜索框，提供清除条件的操作。下例的 `clearFilters` 同时重置查询条件和页码。

```tsx
<Empty>
  <EmptyHeader>
    <EmptyTitle>没有匹配的记录</EmptyTitle>
    <EmptyDescription>试试其他关键词或清除筛选条件。</EmptyDescription>
  </EmptyHeader>
  <EmptyContent>
    <Button type="button" variant="outline" onClick={clearFilters}>清除筛选</Button>
  </EmptyContent>
</Empty>
```
