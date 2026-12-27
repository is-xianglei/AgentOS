# 弹层、菜单与命令

触发器需要可用的键盘焦点。自定义触发按钮用 `render` 合并成单个可交互元素，
不要让按钮包住另一个按钮。若把 `Button` 改成链接，同时传 `nativeButton={false}` 和真实 `href`。
弹层沿用组件提供的 Portal 和层级。关闭后将焦点留在合理的位置。

## 选用弹层

| 模块 | 结构与用法 |
| --- | --- |
| `dialog` | 单项任务用 `Dialog`，`DialogContent` 内放 `DialogHeader`、`DialogTitle`、`DialogDescription` 和正文。`DialogFooter` 内取消用 `DialogClose`，异步提交成功后再受控关闭。 |
| `alert-dialog` | 重要确认用 `AlertDialogContent`，`AlertDialogTitle` 和 `AlertDialogDescription` 说明影响范围。`AlertDialogCancel` 取消，`AlertDialogAction` 处理确认，等待时禁用重复操作。 |
| `sheet` | 对照列表查看详情用 `Sheet`，在 `SheetContent side="right"` 内安排 `SheetHeader`、`SheetTitle` 和 `SheetDescription`。长正文放在 `<ScrollArea className="min-h-0 flex-1">` 中，保留关闭入口。 |
| `drawer` | 移动端短流程使用 `Drawer`、`DrawerTrigger` 和 `DrawerContent`，默认 `swipeDirection="down"`。放置 `DrawerTitle`、`DrawerDescription`，提供可点击的 `DrawerClose`，避免只靠拖动退出。 |
| `popover` | 小型筛选、日期等局部操作用 `Popover`。`PopoverTrigger` 关联 `PopoverContent`，按需传 `align="start"`，用 `PopoverTitle` 与 `PopoverDescription` 说明内容。 |
| `hover-card` | 链接附加预览用 `HoverCard`。`HoverCardTrigger` 提供可点击的 `href`，`HoverCardContent` 显示补充信息。必要内容要能在主页面或链接目标查看。 |
| `tooltip` | `Tooltip` 内用 `TooltipTrigger render={…}` 配 `TooltipContent`。短文本提示不放按钮或链接。触发控件另设名称，全局已有 `TooltipProvider`。 |

弹层也禁止原生滚动条。抽屉、确认框、下拉菜单和导航菜单已接入 `ScrollArea`，
不要在内部用 overflow 再建一层滚动区。较长的 `Popover` 内容用
`<ScrollArea className="max-h-(--available-height)">` 限高，参照日期选择示例。

对话框、确认框、侧栏和抽屉都要有对应的标题。视觉上无需标题时可将标题设为 `sr-only`。
表单较长或预览窗口高度有限时使用 `<DialogContent scrollable>`，确保能滚动到提交按钮。
对照 [编辑表单](../examples/edit-form.tsx) 和 [详情侧栏](../examples/detail-sheet.tsx)。

## 选用菜单

| 模块 | 结构与用法 |
| --- | --- |
| `dropdown-menu` | 常用动作放 `DropdownMenuContent`，用 `DropdownMenuGroup` 收纳 `DropdownMenuItem`，通过 `onClick` 处理动作。单选项用 `DropdownMenuRadioGroup`，多选项用 `DropdownMenuCheckboxItem`。 |
| `context-menu` | 给目标区域加 `ContextMenuTrigger`，在 `ContextMenuContent` 中用 `ContextMenuGroup` 组织 `ContextMenuItem`。右键操作另提供可见的按钮或菜单入口。 |
| `command` | 命令面板用 `CommandDialog` 包含 `Command`、`CommandInput` 和 `CommandList`。结果在 `CommandGroup` 内用 `CommandItem onSelect`，无匹配用 `CommandEmpty`。为弹窗提供本地化的 `title`、`description`。 |

下例中的 `openDetails` 是页面已有的详情打开函数，菜单项直接绑定具体动作。

```tsx
<DropdownMenu>
  <DropdownMenuTrigger render={<Button variant="outline" />}>
    更多操作
  </DropdownMenuTrigger>
  <DropdownMenuContent align="end">
    <DropdownMenuGroup>
      <DropdownMenuItem onClick={openDetails}>查看详情</DropdownMenuItem>
    </DropdownMenuGroup>
  </DropdownMenuContent>
</DropdownMenu>
```
