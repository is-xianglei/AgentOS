import { useRef } from "react"
import { ArrowUpIcon } from "lucide-react"

import { Button } from "@/components/ui/button.tsx"
import { ScrollArea } from "@/components/ui/scroll-area.tsx"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table.tsx"

const orders = Array.from({ length: 48 }, (_, index) => ({
  id: `A-${2048 + index}`,
  customer: ["青禾设计", "北岸书店", "松间工作室"][index % 3],
  product: ["宣传册", "明信片", "手账本", "海报"][index % 4],
  quantity: (1 + index % 7) * 100,
}))

export default function ScrollAreaExample() {
  const viewport = useRef<HTMLDivElement>(null)
  return (
    <div className="flex min-w-0 flex-col gap-6">
      <section className="flex h-56 min-h-0 flex-col gap-2">
        <div className="flex items-center justify-between gap-3">
          <h2 className="text-sm font-medium">订单动态</h2>
          <Button variant="ghost" size="sm" onClick={() => viewport.current?.scrollTo({ top: 0 })}>
            <ArrowUpIcon data-icon="inline-start" />
            回到顶部
          </Button>
        </div>
        <ScrollArea
          className="flex-1 rounded-xl border"
          viewportRef={viewport}
          viewportProps={{ role: "region", "aria-label": "订单动态" }}
        >
          <ol className="divide-y px-4 text-sm">
            {orders.map((order) => (
              <li key={order.id} className="flex flex-wrap items-center gap-3 py-3">
                <span className="font-mono text-muted-foreground">{order.id}</span>
                <span>{order.customer} 确认了{order.product}样稿</span>
              </li>
            ))}
          </ol>
        </ScrollArea>
      </section>
      {/* 表格已集成双向 ScrollArea，只需限制表格容器高度。 */}
      <Table aria-label="待印刷订单" containerClassName="max-h-52" className="min-w-[42rem]">
        <TableHeader className="sticky top-0 bg-background">
          <TableRow>
            <TableHead>订单号</TableHead>
            <TableHead>客户</TableHead>
            <TableHead>品类</TableHead>
            <TableHead>印刷数量</TableHead>
            <TableHead>生产状态</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {orders.map((order) => (
            <TableRow key={order.id}>
              <TableCell>{order.id}</TableCell>
              <TableCell>{order.customer}</TableCell>
              <TableCell>{order.product}</TableCell>
              <TableCell>{order.quantity} 份</TableCell>
              <TableCell>等待排期</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}
