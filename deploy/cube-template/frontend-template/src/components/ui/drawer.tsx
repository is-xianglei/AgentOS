import type { ComponentProps } from "react"
import { Drawer as DrawerPrimitive } from "@base-ui/react/drawer"
import { cn } from "cn"

import { ScrollArea } from "@/components/ui/scroll-area.tsx"

const Drawer = DrawerPrimitive.Root
const DrawerTrigger = DrawerPrimitive.Trigger
const DrawerClose = DrawerPrimitive.Close
const DrawerPortal = DrawerPrimitive.Portal

function DrawerOverlay({ className, ...props }: DrawerPrimitive.Backdrop.Props) {
  return (
    <DrawerPrimitive.Backdrop
      data-slot="drawer-overlay"
      className={cn(
        "fixed inset-0 z-50 bg-black/70 opacity-[calc(1-var(--drawer-swipe-progress,0))]",
        "transition-opacity duration-300 data-swiping:duration-0 data-starting-style:opacity-0 data-ending-style:opacity-0 motion-reduce:transition-none",
        className
      )}
      {...props}
    />
  )
}

function DrawerContent({ children, className, ...props }: DrawerPrimitive.Popup.Props) {
  return (
    <DrawerPortal>
      <DrawerOverlay />
      <DrawerPrimitive.Viewport className="fixed inset-0 z-50">
        <DrawerPrimitive.Popup
          data-slot="drawer-content"
          className={cn(
            "group/drawer absolute flex touch-auto flex-col overflow-hidden bg-popover text-sm text-popover-foreground shadow-lg outline-none",
            "transition-transform duration-300 ease-out data-swiping:select-none data-swiping:duration-0 motion-reduce:transition-none",
            "data-starting-style:[transform:var(--drawer-exit)] data-ending-style:[transform:var(--drawer-exit)]",
            "[transform:translate(var(--drawer-swipe-movement-x),calc(var(--drawer-swipe-movement-y)+var(--drawer-snap-point-offset)))]",
            "data-[swipe-direction=down]:inset-x-0 data-[swipe-direction=down]:bottom-0 data-[swipe-direction=down]:max-h-[90dvh] data-[swipe-direction=down]:rounded-t-3xl data-[swipe-direction=down]:pb-[env(safe-area-inset-bottom)]",
            "data-[swipe-direction=down]:[--drawer-exit:translateY(100%)]",
            "data-[swipe-direction=up]:inset-x-0 data-[swipe-direction=up]:top-0 data-[swipe-direction=up]:max-h-[90dvh] data-[swipe-direction=up]:rounded-b-3xl data-[swipe-direction=up]:pt-[env(safe-area-inset-top)]",
            "data-[swipe-direction=up]:[--drawer-exit:translateY(-100%)]",
            "data-[swipe-direction=left]:inset-y-0 data-[swipe-direction=left]:left-0 data-[swipe-direction=left]:w-[min(24rem,90vw)] data-[swipe-direction=left]:rounded-r-3xl",
            "data-[swipe-direction=left]:[--drawer-exit:translateX(-100%)]",
            "data-[swipe-direction=right]:inset-y-0 data-[swipe-direction=right]:right-0 data-[swipe-direction=right]:w-[min(24rem,90vw)] data-[swipe-direction=right]:rounded-l-3xl",
            "data-[swipe-direction=right]:[--drawer-exit:translateX(100%)]",
            className
          )}
          {...props}
        >
          {/* 把拖动手柄留在 Content 外，让正文仍能正常滚动与选择。 */}
          <div
            aria-hidden
            className="mx-auto mt-3 hidden h-1 w-12 shrink-0 rounded-full bg-muted-foreground/30 group-data-[swipe-direction=down]/drawer:block"
          />
          <DrawerPrimitive.Content className="flex min-h-0 flex-auto flex-col">
            <ScrollArea
              className="flex-auto"
              viewportClassName="overscroll-contain"
              contentClassName="flex min-h-full flex-col"
            >
              {children}
            </ScrollArea>
          </DrawerPrimitive.Content>
        </DrawerPrimitive.Popup>
      </DrawerPrimitive.Viewport>
    </DrawerPortal>
  )
}

function DrawerHeader({ className, ...props }: ComponentProps<"div">) {
  return (
    <div
      data-slot="drawer-header"
      className={cn("flex flex-col gap-2 p-6", className)}
      {...props}
    />
  )
}

function DrawerFooter({ className, ...props }: ComponentProps<"div">) {
  return (
    <div
      data-slot="drawer-footer"
      className={cn("mt-auto flex flex-col gap-2 p-6", className)}
      {...props}
    />
  )
}

function DrawerTitle({ className, ...props }: DrawerPrimitive.Title.Props) {
  return (
    <DrawerPrimitive.Title
      data-slot="drawer-title"
      className={cn("font-heading text-base font-medium", className)}
      {...props}
    />
  )
}

function DrawerDescription({ className, ...props }: DrawerPrimitive.Description.Props) {
  return (
    <DrawerPrimitive.Description
      data-slot="drawer-description"
      className={cn("text-sm text-muted-foreground", className)}
      {...props}
    />
  )
}

export {
  Drawer,
  DrawerTrigger,
  DrawerPortal,
  DrawerOverlay,
  DrawerContent,
  DrawerHeader,
  DrawerFooter,
  DrawerTitle,
  DrawerDescription,
  DrawerClose,
}
