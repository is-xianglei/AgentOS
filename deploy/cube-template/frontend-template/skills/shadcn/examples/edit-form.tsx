import { useId, useRef, useState } from "react"

import { Button } from "@/components/ui/button.tsx"
import {
  Dialog,
  DialogClose,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
  DialogTrigger,
} from "@/components/ui/dialog.tsx"
import { Field, FieldError, FieldGroup, FieldLabel } from "@/components/ui/field.tsx"
import { Input } from "@/components/ui/input.tsx"
import { toast } from "@/components/ui/toast.tsx"

export default function EditFormExample() {
  const nameId = useId()
  const errorId = useId()
  const inputRef = useRef<HTMLInputElement>(null)
  const [open, setOpen] = useState(false)
  const [name, setName] = useState("青禾设计")
  const [draft, setDraft] = useState(name)
  const [error, setError] = useState("")

  return (
    <div className="flex flex-wrap items-center gap-3">
      <span>{name}</span>
      <Dialog
        open={open}
        onOpenChange={(next) => {
          // 取消和按 Esc 关闭都丢弃未提交的输入。
          if (next) {
            setDraft(name)
            setError("")
          }
          setOpen(next)
        }}
      >
        <DialogTrigger render={<Button variant="outline" />}>编辑客户</DialogTrigger>
        <DialogContent scrollable>
          <DialogHeader>
            <DialogTitle>编辑客户</DialogTitle>
            <DialogDescription>修改仅保存在当前示例中，刷新后会还原。</DialogDescription>
          </DialogHeader>
          <form
            noValidate
            className="flex flex-col gap-6"
            onSubmit={(event) => {
              event.preventDefault()
              const value = draft.trim()
              if (!value) {
                setError("请填写客户名称。")
                inputRef.current?.focus()
                return
              }
              setName(value)
              setOpen(false)
              toast.add({ type: "success", title: "客户名称已更新" })
            }}
          >
            <FieldGroup>
              <Field data-invalid={Boolean(error)}>
                <FieldLabel htmlFor={nameId}>客户名称</FieldLabel>
                <Input
                  ref={inputRef}
                  id={nameId}
                  required
                  maxLength={60}
                  value={draft}
                  aria-invalid={Boolean(error)}
                  aria-describedby={error ? errorId : undefined}
                  onChange={(event) => {
                    setDraft(event.currentTarget.value)
                    setError("")
                  }}
                />
                <FieldError id={errorId}>{error}</FieldError>
              </Field>
            </FieldGroup>
            <DialogFooter>
              <DialogClose render={<Button type="button" variant="outline" />}>
                取消
              </DialogClose>
              <Button type="submit">保存</Button>
            </DialogFooter>
          </form>
        </DialogContent>
      </Dialog>
    </div>
  )
}
