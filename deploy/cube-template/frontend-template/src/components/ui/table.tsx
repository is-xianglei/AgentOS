import * as React from "react"
import { cn } from "cn"

import { ScrollArea } from "@/components/ui/scroll-area.tsx"
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from "@/components/ui/tooltip.tsx"

type TableProps = React.ComponentProps<"table"> & {
  containerClassName?: string
}

function Table({ className, containerClassName, ...props }: TableProps) {
  return (
    <ScrollArea
      data-slot="table-container"
      className={cn("w-full", containerClassName)}
      viewportClassName="data-[has-overflow-x]:mb-2.5"
    >
      <Tooltip>
        {({ payload }) => (
          <>
            <table
              data-slot="table"
              className={cn("w-full caption-bottom text-sm", className)}
              {...props}
            />
            {typeof payload === "string" && (
              <TooltipContent className="wrap-anywhere whitespace-pre-wrap">
                {payload}
              </TooltipContent>
            )}
          </>
        )}
      </Tooltip>
    </ScrollArea>
  )
}

function TableHeader({ className, ...props }: React.ComponentProps<"thead">) {
  return (
    <thead
      data-slot="table-header"
      className={cn("[&_tr]:border-b", className)}
      {...props}
    />
  )
}

function TableBody({ className, ...props }: React.ComponentProps<"tbody">) {
  return (
    <tbody
      data-slot="table-body"
      className={cn("[&_tr:last-child]:border-0", className)}
      {...props}
    />
  )
}

function TableFooter({ className, ...props }: React.ComponentProps<"tfoot">) {
  return (
    <tfoot
      data-slot="table-footer"
      className={cn(
        "border-t bg-muted/50 font-medium [&>tr]:last:border-b-0",
        className
      )}
      {...props}
    />
  )
}

function TableRow({ className, ...props }: React.ComponentProps<"tr">) {
  return (
    <tr
      data-slot="table-row"
      className={cn(
        "border-b transition-colors hover:bg-muted/50 has-aria-expanded:bg-muted/50 data-[state=selected]:bg-muted",
        className
      )}
      {...props}
    />
  )
}

function TableHead({
  className,
  hint,
  ...props
}: React.ComponentProps<"th"> & {
  hint?: string
}) {
  const head = (
    <th
      data-slot="table-head"
      className={cn(
        "h-12 px-3 text-left align-middle font-medium whitespace-nowrap text-foreground [&:has([role=checkbox])]:pr-0",
        className
      )}
      {...props}
    />
  )
  return hint ? (
    <TooltipTrigger render={head} payload={hint} delay={350} />
  ) : (
    head
  )
}

function TableCell({
  className,
  hint,
  ...props
}: React.ComponentProps<"td"> & {
  hint?: string
}) {
  const cell = (
    <td
      data-slot="table-cell"
      className={cn(
        "p-3 align-middle whitespace-nowrap [&:has([role=checkbox])]:pr-0",
        className
      )}
      {...props}
    />
  )
  return hint ? (
    <TooltipTrigger render={cell} payload={hint} delay={350} />
  ) : (
    cell
  )
}

function TableCaption({
  className,
  ...props
}: React.ComponentProps<"caption">) {
  return (
    <caption
      data-slot="table-caption"
      className={cn("mt-4 text-sm text-muted-foreground", className)}
      {...props}
    />
  )
}

export {
  Table,
  TableHeader,
  TableBody,
  TableFooter,
  TableHead,
  TableRow,
  TableCell,
  TableCaption,
}
