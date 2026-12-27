import { useId, useState } from "react"
import { ArrowDownIcon, ArrowUpIcon } from "lucide-react"

import { Button } from "@/components/ui/button.tsx"
import {
  Empty,
  EmptyContent,
  EmptyDescription,
  EmptyHeader,
  EmptyTitle,
} from "@/components/ui/empty.tsx"
import { Input } from "@/components/ui/input.tsx"
import { Label } from "@/components/ui/label.tsx"
import { Pagination, PaginationContent, PaginationItem } from "@/components/ui/pagination.tsx"
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from "@/components/ui/table.tsx"

// 前端筛选和排序只适用于已加载的完整数据。远程分页应将条件一并交给服务端。
const customers = [
  { id: "C01", name: "青禾设计", orders: 17 },
  { id: "C02", name: "北岸书店", orders: 24 },
  { id: "C03", name: "松间工作室", orders: 9 },
  { id: "C04", name: "山谷书店", orders: 16 },
  { id: "C05", name: "长河广告", orders: 20 },
]
const pageSize = 3

export default function DataTableExample() {
  const searchId = useId()
  const [query, setQuery] = useState("")
  const [ascending, setAscending] = useState(false)
  const [page, setPage] = useState(1)

  const matches = customers.filter((row) => row.name.includes(query.trim()))
  matches.sort((a, b) => (ascending ? a.orders - b.orders : b.orders - a.orders))
  const pageCount = Math.ceil(matches.length / pageSize)
  const start = (page - 1) * pageSize
  const SortIcon = ascending ? ArrowUpIcon : ArrowDownIcon

  return (
    <section aria-label="客户订单" className="flex min-w-0 flex-col gap-4">
      <Label htmlFor={searchId}>按客户名称筛选</Label>
      <Input
        id={searchId}
        type="search"
        placeholder="例如，书店"
        value={query}
        onChange={(event) => {
          setQuery(event.currentTarget.value)
          setPage(1)
        }}
      />
      <Table aria-label="客户订单量">
        <TableHeader>
          <TableRow>
            <TableHead scope="col">客户</TableHead>
            <TableHead scope="col" aria-sort={ascending ? "ascending" : "descending"}>
              <Button
                variant="ghost"
                size="sm"
                onClick={() => {
                  setAscending(!ascending)
                  setPage(1)
                }}
              >
                订单数
                <SortIcon data-icon="inline-end" aria-hidden />
              </Button>
            </TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {matches.slice(start, start + pageSize).map((row) => (
            <TableRow key={row.id}>
              <TableCell>{row.name}</TableCell>
              <TableCell className="tabular-nums">{row.orders}</TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
      {pageCount === 0 ? (
        <Empty role="status">
          <EmptyHeader>
            <EmptyTitle>没有匹配的客户</EmptyTitle>
            <EmptyDescription>试试更短的客户名称。</EmptyDescription>
          </EmptyHeader>
          <EmptyContent>
            <Button variant="outline" onClick={() => setQuery("")}>
              清除筛选
            </Button>
          </EmptyContent>
        </Empty>
      ) : (
        <Pagination aria-label="客户列表分页">
          <PaginationContent>
            <PaginationItem>
              <Button
                size="sm"
                variant="outline"
                disabled={page === 1}
                onClick={() => setPage(page - 1)}
              >
                上一页
              </Button>
            </PaginationItem>
            <PaginationItem>
              <span role="status" className="px-2 text-sm tabular-nums">
                共 {matches.length} 条，第 {page} / {pageCount} 页
              </span>
            </PaginationItem>
            <PaginationItem>
              <Button
                size="sm"
                variant="outline"
                disabled={page === pageCount}
                onClick={() => setPage(page + 1)}
              >
                下一页
              </Button>
            </PaginationItem>
          </PaginationContent>
        </Pagination>
      )}
    </section>
  )
}
