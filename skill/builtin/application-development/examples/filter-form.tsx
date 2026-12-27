import { useId, useState } from 'react'
import { Button } from '@/components/ui/button.tsx'
import { Field, FieldGroup, FieldLabel } from '@/components/ui/field.tsx'
import { Input } from '@/components/ui/input.tsx'

// 父组件收到空字符串时移除名称条件，重置分页，再同步刷新列表和统计。
export function NameFilter({ onApply }: { onApply: (name: string) => void }) {
  const id = useId()
  const [draft, setDraft] = useState('')

  function apply() {
    const name = draft.trim()
    setDraft(name)
    onApply(name)
  }

  return (
    <FieldGroup role="form" aria-label="按名称筛选">
      <Field>
        <FieldLabel htmlFor={id}>名称</FieldLabel>
        <Input
          id={id}
          value={draft}
          onChange={event => setDraft(event.currentTarget.value)}
          onKeyDown={event => {
            if (event.key !== 'Enter' || event.repeat || event.nativeEvent.isComposing) return
            event.preventDefault()
            apply()
          }}
        />
      </Field>
      <Button type="button" onClick={apply}>应用筛选</Button>
    </FieldGroup>
  )
}
