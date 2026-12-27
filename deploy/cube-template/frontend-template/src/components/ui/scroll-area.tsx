import type { Ref } from "react"
import { ScrollArea as ScrollAreaPrimitive } from "@base-ui/react/scroll-area"
import { cn } from "cn"

type ScrollAreaProps = ScrollAreaPrimitive.Root.Props & {
  viewportClassName?: string
  viewportRef?: Ref<HTMLDivElement>
  viewportProps?: Omit<
    ScrollAreaPrimitive.Viewport.Props,
    "className" | "children"
  >
  contentClassName?: string
}

function ScrollArea({
  className,
  children,
  viewportClassName,
  viewportRef,
  viewportProps,
  contentClassName,
  ...props
}: ScrollAreaProps) {
  return (
    <ScrollAreaPrimitive.Root
      data-slot="scroll-area"
      className={cn("relative flex min-h-0 min-w-0 flex-col", className)}
      {...props}
    >
      <ScrollAreaPrimitive.Viewport
        ref={viewportRef}
        data-slot="scroll-area-viewport"
        className={cn(
          "size-full min-h-0 min-w-0 rounded-[inherit] outline-none focus-visible:ring-2 focus-visible:ring-ring/50 focus-visible:ring-inset",
          viewportClassName
        )}
        {...viewportProps}
      >
        {/* 内容变化时重新测量滚动条，同时允许长文本在窄屏内换行。 */}
        <ScrollAreaPrimitive.Content
          data-slot="scroll-area-content"
          style={{ minWidth: 0 }}
          className={contentClassName}
        >
          {children}
        </ScrollAreaPrimitive.Content>
      </ScrollAreaPrimitive.Viewport>
      <ScrollBar />
      <ScrollBar orientation="horizontal" />
      <ScrollAreaPrimitive.Corner />
    </ScrollAreaPrimitive.Root>
  )
}

function ScrollBar({
  className,
  orientation = "vertical",
  ...props
}: ScrollAreaPrimitive.Scrollbar.Props) {
  return (
    <ScrollAreaPrimitive.Scrollbar
      data-slot="scroll-area-scrollbar"
      data-orientation={orientation}
      orientation={orientation}
      className={cn(
        "z-10 flex touch-none p-0.5 opacity-65 transition-opacity select-none data-hovering:opacity-100 data-scrolling:opacity-100 motion-reduce:transition-none forced-colors:opacity-100 pointer-coarse:pointer-events-none",
        "data-horizontal:h-2.5 data-horizontal:flex-col data-vertical:w-2.5",
        className
      )}
      {...props}
    >
      <ScrollAreaPrimitive.Thumb
        data-slot="scroll-area-thumb"
        className="relative flex-1 rounded-full bg-muted-foreground/45 hover:bg-muted-foreground/70 forced-colors:bg-[CanvasText]"
      />
    </ScrollAreaPrimitive.Scrollbar>
  )
}

export { ScrollArea, ScrollBar }
