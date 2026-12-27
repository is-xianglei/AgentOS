// 排版沿用页面的标题层级。嵌入已有主标题的页面时，将下方标题依次降一级。
export default function TypographyExample() {
  return (
    <article lang="zh-CN" className="mx-auto flex max-w-prose flex-col gap-5">
      <header className="flex flex-col gap-2">
        <h1 className="text-3xl font-semibold tracking-tight text-balance">怎样阅读交付周报</h1>
        <p className="text-lg text-muted-foreground">先看按时交付率，再定位延期的订单。</p>
      </header>
      <section className="flex flex-col gap-3">
        <h2 className="text-2xl font-semibold tracking-tight">统计范围</h2>
        <p className="leading-7">
          周报按约定交付日期统计订单。跨周完成的订单仍计入原定交付周。
        </p>
        <h3 className="text-lg font-medium">计算步骤</h3>
        <ol className="list-decimal pl-6 leading-7">
          <li>从当周到期的订单中排除已取消的订单。</li>
          <li>统计按时完成的订单数，用它除以当周有效订单数。</li>
        </ol>
        <blockquote className="border-s-2 ps-4 text-muted-foreground">
          当周没有有效订单时，报表显示“暂无数据”，避免将缺失值误读为 0%。
        </blockquote>
      </section>
      <footer>
        <small className="text-muted-foreground">
          导出表中的 <code className="rounded bg-muted px-1 font-mono">due_date</code>{" "}
          表示约定交付日期。
        </small>
      </footer>
    </article>
  )
}
