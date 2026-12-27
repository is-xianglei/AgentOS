# 消息、附件与过程展示

对话使用模板的消息组件。消息内容、文件名和代码按不可信文本渲染。
只展示业务允许用户看到的数据和操作状态。

| 模块 | 结构与用法 |
| --- | --- |
| `message-scroller` | `MessageScrollerProvider` 包含 `MessageScroller`，依次嵌套 `MessageScrollerViewport`、`MessageScrollerContent` 和 `MessageScrollerItem`。每行提供稳定 `messageId`。`MessageScrollerButton` 放在视口后、根组件内。 |
| `message` | `Message align="end"` 表示本人，其他人用 `"start"`。`MessageAvatar` 放头像，`MessageContent` 包含 `MessageHeader`、正文和 `MessageFooter`。同一发送者连续消息可用 `MessageGroup`。 |
| `bubble` | 消息表面用 `Bubble` 包含 `BubbleContent`。他人消息可用 `variant="secondary"`，无背景正文用 `ghost`。多段气泡放 `BubbleGroup`，表情反馈放 `BubbleReactions`。 |
| `attachment` | 多附件用 `AttachmentGroup`，单项用 `AttachmentMedia` 和 `AttachmentContent` 组合预览、`AttachmentTitle` 与 `AttachmentDescription`。`Attachment state` 按实际上传阶段变化，失败时提供 `AttachmentAction`。 |
| `marker` | 系统通知与日期分界使用 `Marker` 和 `MarkerContent`，需要分隔线时用 `variant="separator"`，可选图标放 `MarkerIcon`。 |
| `trace` | 同一业务过程使用 `Trace`，每步为 `TraceLine`，包含 `TraceIcon`、`TraceTitle`、`TraceDescription`。进行中用 `status="running"`，失败用 `"error"`。可展开的行用 `TraceCollapsibleTrigger` 包住该行，并配 `TraceCollapsibleContent`。 |
| `code-block` | 以字符串传给 `CodeBlockContent`，按需加 `lineNumbers` 或 `wrap`。在 `CodeBlockHeader` 中放 `CodeBlockTitle`，复制按钮用 `CodeBlockCopyButton value={code}` 传原始文本，避免插入原始 HTML。 |

## 可跟随新消息的列表

让父容器提供有限高度和 `min-h-0`。列表的每个直接子项都用 `MessageScrollerItem` 包裹，
包括日期分隔。流式追加时保留同一条消息的 ID，滚动跟随、锚定和跳转交给滚动组件。
以下片段中的 `rows` 每项包含唯一字符串 `id`、布尔值 `mine` 和正文 `text`。

```tsx
<MessageScrollerProvider autoScroll>
  <MessageScroller>
    <MessageScrollerViewport>
      <MessageScrollerContent>
        {rows.map((row) => (
          <MessageScrollerItem key={row.id} messageId={row.id} scrollAnchor={row.mine}>
            <Message align={row.mine ? "end" : "start"}>
              <MessageContent>
                <Bubble variant={row.mine ? "default" : "secondary"}>
                  <BubbleContent>{row.text}</BubbleContent>
                </Bubble>
              </MessageContent>
            </Message>
          </MessageScrollerItem>
        ))}
      </MessageScrollerContent>
    </MessageScrollerViewport>
    <MessageScrollerButton aria-label="跳到最新消息" />
  </MessageScroller>
</MessageScrollerProvider>
```
