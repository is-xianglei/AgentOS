# 按钮、表单与选择

每个输入项都要有可访问名称。控件的受控值和默认值二选一，按事件返回值更新状态。
示例见 [编辑表单](../examples/edit-form.tsx) 和 [日期选择](../examples/date-picker.tsx)。

## 按钮和操作组

| 模块 | 结构与用法 |
| --- | --- |
| `button` | `Button` 用 `variant="outline"` 表示次要操作，`destructive` 表示危险操作。表单内明确 `type`。提交中用 `disabled` 配 `Spinner`，没有 `isLoading`。 |
| `button-group` | `ButtonGroup` 组合相邻操作，传 `aria-label`。分隔用 `ButtonGroupSeparator`，纵向排列用 `orientation="vertical"`，与需要保持选中状态的开关组区分。 |
| `toggle` | `Toggle` 用 `pressed` 和 `onPressedChange` 切换单个状态，如固定列。仅图标时补充描述动作的 `aria-label`。 |
| `toggle-group` | `ToggleGroup` 下放有独立 `value` 的 `ToggleGroupItem`。单选也用数组，如 `defaultValue={["week"]}`，多选加 `multiple`。必选时处理取消后返回的空数组。 |

## 字段与输入

| 模块 | 结构与用法 |
| --- | --- |
| `field` | `FieldGroup` 包含 `Field`，用 `FieldLabel`、控件、`FieldDescription` 和 `FieldError` 组织每项。关联的多项选择用 `FieldSet` 和 `FieldLegend`。禁用时同步 `Field data-disabled` 与控件 `disabled`。 |
| `label` | 独立控件用 `Label htmlFor` 匹配唯一 `id`。多行列表用稳定 ID 或 `useId()`，不要只依赖占位符。 |
| `input` | `Input` 使用原生 `type`、`name` 和 `onChange`。表单值取 `event.currentTarget.value`，数字输入单独处理清空和范围校验。 |
| `textarea` | 多行文本使用内置 `Textarea`，限制高度时由组件自己的滑块滚动，禁止裸写 textarea。用 `rows`、`maxLength` 及关联说明告知限制，保留换行。 |
| `input-group` | `InputGroup` 内用 `InputGroupInput` 或 `InputGroupTextarea`。附属内容放 `InputGroupAddon`，用 `align="inline-end"` 指定后缀，内嵌动作使用 `InputGroupButton`。 |
| `input-otp` | `InputOTP` 设 `maxLength` 和 `autoComplete="one-time-code"`，`InputOTPGroup` 内每个 `InputOTPSlot` 按 `index` 从 0 连续编号。值按字符串保留前导零，避免记录验证码。 |
| `questionnaire` | 分步问卷用 `Questionnaire`，它本身是表单。每个 `QuestionnaireItem` 有唯一 `name`，题干用 `QuestionnaireTitle`。在 `QuestionnaireChoices` 中为每个 `QuestionnaireChoice` 指定 `value`，内部同时放 `QuestionnaireChoiceInput` 和 `QuestionnaireChoiceLabel`。 |

校验错误既要呈现在字段旁，也要让辅助技术读到。以下片段中的 `error` 是当前字段的错误文本。

```tsx
<FieldGroup>
  <Field data-invalid={Boolean(error)}>
    <FieldLabel htmlFor="contact">联系人</FieldLabel>
    <Input
      id="contact"
      name="contact"
      required
      aria-invalid={Boolean(error)}
      aria-describedby={error ? "contact-error" : undefined}
    />
    {error && <FieldError id="contact-error">{error}</FieldError>}
  </Field>
</FieldGroup>
```

## 分步问卷

在根组件内依次放所有题目和导航按钮。用 `QuestionnairePrevious`、`QuestionnaireNext` 切换，
`QuestionnaireSkip` 只在可选题显示。末步点击 `QuestionnaireSubmit` 或跳过最后的可选题，
校验通过后触发根组件的 `onSubmit`。
先用 `preventDefault()` 阻止页面跳转，同步读取 `new FormData(event.currentTarget)`，
再交给提交逻辑。多选题在 `QuestionnaireItem` 上加 `multiple` 并用 `getAll(name)` 读取全部答案。
以下示例只收集本地答案，`onComplete` 接收表单数据。

```tsx
<Questionnaire
  onSubmit={(event) => {
    event.preventDefault()
    onComplete(new FormData(event.currentTarget))
  }}
>
  <QuestionnaireItem name="channel" required>
    <QuestionnaireTitle>希望通过哪种方式收到通知？</QuestionnaireTitle>
    <QuestionnaireChoices>
      {["邮件", "站内消息"].map((channel) => (
        <QuestionnaireChoice key={channel} value={channel}>
          <QuestionnaireChoiceInput />
          <QuestionnaireChoiceLabel>{channel}</QuestionnaireChoiceLabel>
        </QuestionnaireChoice>
      ))}
    </QuestionnaireChoices>
    <QuestionnaireError>请先选择通知方式。</QuestionnaireError>
  </QuestionnaireItem>
  <QuestionnaireItem name="note">
    <QuestionnaireTitle>还有其他要求吗？</QuestionnaireTitle>
    <QuestionnaireInput aria-label="其他要求" />
  </QuestionnaireItem>
  <div className="flex gap-2">
    <QuestionnairePrevious />
    <QuestionnaireSkip />
    <QuestionnaireNext />
    <QuestionnaireSubmit />
  </div>
</Questionnaire>
```

## 选项、开关和日期

| 模块 | 结构与用法 |
| --- | --- |
| `checkbox` | `Checkbox` 绑定布尔值 `checked` 和 `onCheckedChange`。全选框的部分选中状态由单独的 `indeterminate` 布尔属性表达。 |
| `switch` | `Switch` 用于开关设置，配横向 `Field`，用 `checked` 和 `onCheckedChange`。异步保存失败时恢复状态并展示原因。 |
| `radio-group` | `RadioGroup` 用 `value` 和 `onValueChange` 管理互斥选择，每个 `RadioGroupItem` 提供独立的值和可点击标签。 |
| `select` | 固定选项在 `Select items` 中提供标签和值。`SelectTrigger` 包住 `SelectValue`，`SelectContent` 内按 `SelectGroup` 组织 `SelectItem`。单选变化要能处理 `null`，多选用 `multiple` 和数组。 |
| `native-select` | 仅短选项且需要系统单选时用 `NativeSelect` 包含 `NativeSelectOption`，按原生 `onChange` 读取字符串。提供可见标签和 `name`。长列表或多选使用 `Select` 或 `Combobox`，避免系统弹出列表出现原生滚动条。 |
| `combobox` | 可筛选列表用 `Combobox items`，输入用 `ComboboxInput`。`ComboboxContent` 内放 `ComboboxEmpty` 和 `ComboboxList`，在列表的渲染函数中返回 `ComboboxItem`。区分查询文本和选中值。 |
| `slider` | 通过 `Slider min`、`max` 和 `step` 限制范围。单值用数字，区间用两个数字组成的数组。用 `onValueChange` 同步可见读数并标注单位。 |
| `calendar` | `Calendar mode="single"` 的 `selected` 是日期或空值，`onSelect` 允许取消。区间改用 `mode="range"`，保留尚未选完的起止状态。 |
| `date-picker` | 用 `PopoverTrigger render={<Button />}` 打开 `PopoverContent` 中的 `Calendar`。选定时更新按钮文案并关闭。日期字段按当地年月日序列化，避免 UTC 换日。 |

固定选项的标签和值在同一个数组维护，避免选择后出现内部代码。

```tsx
const states = [
  { label: "全部状态", value: null },
  { label: "待处理", value: "pending" },
  { label: "已完成", value: "done" },
]

function StatusFilter() {
  return (
    <Select items={states}>
      <SelectTrigger aria-label="状态"><SelectValue /></SelectTrigger>
      <SelectContent alignItemWithTrigger={false}>
        <SelectGroup>
          {states.map(({ label, value }) => (
            <SelectItem key={value ?? "all"} value={value}>{label}</SelectItem>
          ))}
        </SelectGroup>
      </SelectContent>
    </Select>
  )
}
```
