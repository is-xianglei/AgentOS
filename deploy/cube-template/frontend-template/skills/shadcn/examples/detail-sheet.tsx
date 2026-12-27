import { Badge } from "@/components/ui/badge.tsx"
import { Button } from "@/components/ui/button.tsx"
import { ScrollArea } from "@/components/ui/scroll-area.tsx"
import {
  Sheet,
  SheetClose,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
  SheetTrigger,
} from "@/components/ui/sheet.tsx"
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs.tsx"

export default function DetailSheetExample() {
  return (
    <Sheet>
      <SheetTrigger render={<Button variant="outline" />}>查看订单详情</SheetTrigger>
      <SheetContent side="right">
        <SheetHeader>
          <SheetTitle>订单 A-2048</SheetTitle>
          <SheetDescription>青禾设计 · 宣传册印制</SheetDescription>
        </SheetHeader>
        {/* 限制内容区滚动范围，使小尺寸预览窗口也能操作底部按钮。 */}
        <ScrollArea className="flex-1 px-6">
          <Tabs defaultValue="summary">
            <TabsList aria-label="订单详情">
              <TabsTrigger value="summary">概览</TabsTrigger>
              <TabsTrigger value="history">进度</TabsTrigger>
            </TabsList>
            <TabsContent value="summary">
              <dl className="grid grid-cols-[auto_1fr] gap-3 py-4">
                <dt className="text-muted-foreground">状态</dt>
                <dd>
                  <Badge variant="secondary">印制中</Badge>
                </dd>
                <dt className="text-muted-foreground">数量</dt>
                <dd>500 册</dd>
              </dl>
            </TabsContent>
            <TabsContent value="history">
              <ol className="flex list-decimal flex-col gap-3 py-4 ps-5">
                <li>客户已确认样稿</li>
                <li>印刷车间已接单</li>
              </ol>
            </TabsContent>
          </Tabs>
        </ScrollArea>
        <SheetFooter>
          <SheetClose render={<Button variant="outline" />}>关闭</SheetClose>
        </SheetFooter>
      </SheetContent>
    </Sheet>
  )
}
