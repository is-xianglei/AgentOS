import { cn } from "cn"
import * as ResizablePrimitive from "react-resizable-panels"

import { ScrollArea } from "@/components/ui/scroll-area.tsx"

function ResizablePanelGroup({
  className,
  ...props
}: ResizablePrimitive.GroupProps) {
  return (
    <ResizablePrimitive.Group
      data-slot="resizable-panel-group"
      className={cn(
        "flex h-full w-full aria-[orientation=vertical]:flex-col",
        className
      )}
      {...props}
    />
  )
}

function ResizablePanel({ children, style, className, ...props }: ResizablePrimitive.PanelProps) {
  // 分栏库默认给内部容器设置可滚动样式，面板缩小时只让 ScrollArea 接管溢出。
  return (
    <ResizablePrimitive.Panel
      data-slot="resizable-panel"
      style={{ ...style, overflow: "hidden" }}
      {...props}
    >
      <ScrollArea className="size-full" contentClassName={cn("min-h-full", className)}>
        {children}
      </ScrollArea>
    </ResizablePrimitive.Panel>
  )
}

function ResizableHandle({
  withHandle,
  className,
  ...props
}: ResizablePrimitive.SeparatorProps & {
  withHandle?: boolean
}) {
  return (
    <ResizablePrimitive.Separator
      data-slot="resizable-handle"
      className={cn(
        "relative flex w-px items-center justify-center bg-border ring-offset-background after:absolute after:inset-y-0 after:left-1/2 after:w-1 after:-translate-x-1/2 focus-visible:ring-1 focus-visible:ring-ring focus-visible:outline-hidden aria-[orientation=horizontal]:h-px aria-[orientation=horizontal]:w-full aria-[orientation=horizontal]:after:left-0 aria-[orientation=horizontal]:after:h-1 aria-[orientation=horizontal]:after:w-full aria-[orientation=horizontal]:after:translate-x-0 aria-[orientation=horizontal]:after:-translate-y-1/2 [&[aria-orientation=horizontal]>div]:rotate-90",
        className
      )}
      {...props}
    >
      {withHandle && (
        <div className="z-10 flex h-8 w-2 shrink-0 items-center justify-center rounded-full bg-foreground/50">
          <span
            className="h-1.5 w-1 rounded-full bg-background"
            aria-hidden="true"
          />
        </div>
      )}
    </ResizablePrimitive.Separator>
  )
}

export { ResizableHandle, ResizablePanel, ResizablePanelGroup }
