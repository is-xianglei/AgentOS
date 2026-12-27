import { useId, useState } from "react"
import { CalendarIcon } from "lucide-react"
import { zhCN } from "react-day-picker/locale"

import { Button } from "@/components/ui/button.tsx"
import { Calendar } from "@/components/ui/calendar.tsx"
import { Field, FieldLabel } from "@/components/ui/field.tsx"
import { Popover, PopoverContent, PopoverTrigger } from "@/components/ui/popover.tsx"
import { ScrollArea } from "@/components/ui/scroll-area.tsx"

export default function DatePickerExample() {
  const triggerId = useId()
  const [open, setOpen] = useState(false)
  const [date, setDate] = useState<Date>()

  // 日历选择的是本地日期，转成 UTC 时间戳再截取日期可能跨天。
  const label = date?.toLocaleDateString("zh-CN", { dateStyle: "long" })

  return (
    <Field className="max-w-xs">
      <FieldLabel htmlFor={triggerId}>交付日期</FieldLabel>
      <Popover open={open} onOpenChange={setOpen}>
        <PopoverTrigger
          id={triggerId}
          render={<Button type="button" variant="outline" className="justify-start" />}
        >
          <CalendarIcon data-icon="inline-start" aria-hidden />
          {label ?? "选择日期"}
        </PopoverTrigger>
        <PopoverContent
          align="start"
          aria-label="选择交付日期"
          className="w-auto max-w-(--available-width) p-0"
        >
          <ScrollArea className="max-h-(--available-height)">
            <Calendar
              mode="single"
              autoFocus
              locale={zhCN}
              defaultMonth={date}
              selected={date}
              onSelect={(value) => {
                setDate(value)
                setOpen(false)
              }}
            />
            <Button
              type="button"
              variant="ghost"
              size="sm"
              className="m-2"
              disabled={!date}
              onClick={() => {
                setDate(undefined)
                setOpen(false)
              }}
            >
              清除日期
            </Button>
          </ScrollArea>
        </PopoverContent>
      </Popover>
    </Field>
  )
}
