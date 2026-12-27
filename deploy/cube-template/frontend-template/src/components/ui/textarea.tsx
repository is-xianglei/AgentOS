import * as React from "react"
import { ScrollArea as ScrollAreaPrimitive } from "@base-ui/react/scroll-area"
import { cn } from "cn"

import { ScrollBar } from "@/components/ui/scroll-area.tsx"

function Textarea({
  className,
  onInput,
  onScroll,
  ...props
}: React.ComponentProps<"textarea">) {
  const root = React.useRef<HTMLDivElement>(null)

  // 编辑器没有可观测的 Content 子节点。值改变而视口尺寸不变时也要重算滑块。
  function refreshScrollbars() {
    root.current?.querySelector("textarea")?.dispatchEvent(new CustomEvent("scroll"))
  }

  React.useLayoutEffect(refreshScrollbars, [props.value, props.defaultValue])
  React.useEffect(() => {
    const form = root.current?.querySelector("textarea")?.form
    const afterReset = () => queueMicrotask(refreshScrollbars)
    form?.addEventListener("reset", afterReset)
    return () => form?.removeEventListener("reset", afterReset)
  }, [props.form])

  return (
    <ScrollAreaPrimitive.Root
      ref={root}
      data-slot="scroll-area"
      className="relative w-full min-w-0 in-data-[slot=input-group]:flex-1"
    >
      {/* 直接以编辑器作为视口，保留原生光标、选区、表单及 ref 语义。 */}
      <ScrollAreaPrimitive.Viewport
        tabIndex={0}
        render={
          <textarea
            data-slot="textarea"
            data-scroll-area-viewport=""
            className={cn(
              "flex field-sizing-content min-h-16 w-full resize-none rounded-xl border border-input bg-input/30 px-3 py-3 text-base transition-colors outline-none placeholder:text-muted-foreground focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-destructive aria-invalid:ring-[3px] aria-invalid:ring-destructive/20 md:text-sm dark:aria-invalid:border-destructive/50 dark:aria-invalid:ring-destructive/40",
              className
            )}
            onInput={(event) => {
              onInput?.(event)
              if (props.value == null) refreshScrollbars()
            }}
            onScroll={(event) => {
              if (!(event.nativeEvent instanceof CustomEvent)) onScroll?.(event)
            }}
            {...props}
          />
        }
      />
      <ScrollBar />
      <ScrollBar orientation="horizontal" />
      <ScrollAreaPrimitive.Corner />
    </ScrollAreaPrimitive.Root>
  )
}

export { Textarea }
