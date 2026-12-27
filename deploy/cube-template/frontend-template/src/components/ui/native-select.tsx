import type { ComponentProps } from "react"
import { ScrollArea as ScrollAreaPrimitive } from "@base-ui/react/scroll-area"
import { cn } from "cn"
import { ChevronDownIcon } from "lucide-react"

import { ScrollBar } from "@/components/ui/scroll-area.tsx"

type NativeSelectProps = Omit<ComponentProps<"select">, "size"> & {
  size?: "default" | "sm"
}

function NativeSelect({ className, size = "default", multiple, ...props }: NativeSelectProps) {
  const control = (
    <select
      data-slot="native-select"
      data-size={size}
      multiple={multiple}
      className={cn(
        "w-full min-w-0 appearance-none rounded-4xl border border-input bg-input/30 px-3 text-base outline-none transition-colors md:text-sm",
        "focus-visible:border-ring focus-visible:ring-[3px] focus-visible:ring-ring/50 disabled:cursor-not-allowed disabled:opacity-50 aria-invalid:border-destructive aria-invalid:ring-destructive/20",
        multiple ? "rounded-xl py-2" : "h-9 pe-9 data-[size=sm]:h-8",
        className
      )}
      {...props}
    />
  )

  // 多选框本身就是列表视口，保留选区、表单提交和原有的键盘行为。
  if (multiple) {
    return (
      <ScrollAreaPrimitive.Root data-slot="native-select-wrapper" className="w-fit max-w-full">
        <ScrollAreaPrimitive.Viewport data-scroll-area-viewport="" tabIndex={0} render={control} />
        <ScrollBar />
      </ScrollAreaPrimitive.Root>
    )
  }

  return (
    <div data-slot="native-select-wrapper" className="relative w-fit max-w-full">
      {control}
      <ChevronDownIcon
        aria-hidden
        className="pointer-events-none absolute end-3 top-1/2 size-4 -translate-y-1/2 text-muted-foreground"
      />
    </div>
  )
}

function NativeSelectOption({ className, ...props }: ComponentProps<"option">) {
  return (
    <option
      data-slot="native-select-option"
      className={cn("bg-popover text-popover-foreground", className)}
      {...props}
    />
  )
}

function NativeSelectOptGroup({ className, ...props }: ComponentProps<"optgroup">) {
  return (
    <optgroup
      data-slot="native-select-optgroup"
      className={cn("bg-popover text-muted-foreground", className)}
      {...props}
    />
  )
}

export { NativeSelect, NativeSelectOption, NativeSelectOptGroup }
