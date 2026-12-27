import { Bar, BarChart, CartesianGrid, XAxis, YAxis } from "recharts"

import { Badge } from "@/components/ui/badge.tsx"
import {
  Card,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from "@/components/ui/card.tsx"
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
  type ChartConfig,
} from "@/components/ui/chart.tsx"

const weeklyOrders = [
  { day: "周一", orders: 18 },
  { day: "周二", orders: 24 },
  { day: "周三", orders: 19 },
  { day: "周四", orders: 28 },
  { day: "周五", orders: 32 },
  { day: "周六", orders: 15 },
  { day: "周日", orders: 14 },
]

// 图例、悬浮提示和图形用同一字段名查找主题色和本地化标签。
const config = {
  orders: { label: "订单量", color: "var(--chart-1)" },
} satisfies ChartConfig

export default function DashboardExample() {
  const total = weeklyOrders.reduce((sum, row) => sum + row.orders, 0)
  const peak = weeklyOrders.reduce((a, b) => (a.orders > b.orders ? a : b))
  const metrics = [
    { label: "本周订单", value: total, note: "7 天合计" },
    { label: "单日最高", value: peak.orders, note: peak.day },
  ]

  return (
    <section aria-label="订单概览" className="grid min-w-0 gap-4 sm:grid-cols-2">
      {metrics.map((metric) => (
        <Card key={metric.label} size="sm">
          <CardHeader>
            <CardTitle>{metric.label}</CardTitle>
          </CardHeader>
          <CardContent className="flex flex-wrap items-center gap-2">
            <strong className="text-3xl tabular-nums">{metric.value}</strong>
            <Badge variant="secondary">{metric.note}</Badge>
          </CardContent>
        </Card>
      ))}
      <Card className="min-w-0 sm:col-span-2">
        <CardHeader>
          <CardTitle>每日订单量</CardTitle>
          <CardDescription>用左右方向键查看每天的订单数。</CardDescription>
        </CardHeader>
        <CardContent>
          <ChartContainer className="h-56 w-full" config={config}>
            <BarChart accessibilityLayer data={weeklyOrders}>
              <CartesianGrid vertical={false} />
              <XAxis dataKey="day" tickLine={false} axisLine={false} />
              <YAxis allowDecimals={false} width={32} tickLine={false} axisLine={false} />
              <ChartTooltip content={<ChartTooltipContent />} />
              <Bar dataKey="orders" fill="var(--color-orders)" radius={4} />
            </BarChart>
          </ChartContainer>
        </CardContent>
      </Card>
    </section>
  )
}
