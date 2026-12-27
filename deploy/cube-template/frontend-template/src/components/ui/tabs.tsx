import { Tabs as TabsPrimitive } from "@base-ui/react/tabs"
import { cn } from "cn"

import { buttonVariants } from "@/components/ui/button.tsx"
import { ScrollArea } from "@/components/ui/scroll-area.tsx"

function Tabs({ className, ...props }: TabsPrimitive.Root.Props) {
  return (
    <TabsPrimitive.Root
      data-slot="tabs"
      className={cn("group/tabs flex flex-col gap-2", className)}
      {...props}
    />
  )
}

function TabsList({
  className,
  containerClassName,
  ...props
}: TabsPrimitive.List.Props & { containerClassName?: string }) {
  return (
    <ScrollArea
      className={cn("w-fit max-w-full shrink-0", containerClassName)}
      viewportProps={{ tabIndex: -1 }}
      contentClassName="data-[has-overflow-x]:pb-2.5"
    >
      <TabsPrimitive.List
        data-slot="tabs-list"
        className={cn(
          "flex w-max min-w-full items-center gap-0.5 rounded-lg border bg-background p-0.5",
          className
        )}
        {...props}
      />
    </ScrollArea>
  )
}

function TabsTrigger({ className, ...props }: TabsPrimitive.Tab.Props) {
  return (
    <TabsPrimitive.Tab
      data-slot="tabs-trigger"
      className={cn(
        buttonVariants({ variant: "ghost", size: "sm" }),
        "rounded-sm data-active:bg-muted data-active:text-foreground",
        className
      )}
      {...props}
    />
  )
}

function TabsContent({ className, ...props }: TabsPrimitive.Panel.Props) {
  return (
    <TabsPrimitive.Panel
      data-slot="tabs-content"
      className={cn("min-w-0 outline-none data-hidden:hidden", className)}
      {...props}
    />
  )
}

export { Tabs, TabsContent, TabsList, TabsTrigger }
