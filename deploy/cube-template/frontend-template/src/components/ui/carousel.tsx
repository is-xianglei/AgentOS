import * as React from "react"
import { cn } from "cn"
import useEmblaCarousel, { type UseEmblaCarouselType } from "embla-carousel-react"
import { ArrowLeftIcon, ArrowRightIcon } from "lucide-react"

import { Button } from "@/components/ui/button.tsx"

type CarouselApi = NonNullable<UseEmblaCarouselType[1]>
type CarouselProps = React.ComponentProps<"div"> & {
  opts?: Parameters<typeof useEmblaCarousel>[0]
  plugins?: Parameters<typeof useEmblaCarousel>[1]
  orientation?: "horizontal" | "vertical"
  setApi?: (api: CarouselApi) => void
}

type CarouselState = {
  viewportRef: UseEmblaCarouselType[0]
  api: UseEmblaCarouselType[1]
  vertical: boolean
  canScrollPrev: boolean
  canScrollNext: boolean
}

const CarouselContext = React.createContext<CarouselState | null>(null)

function useCarousel() {
  const state = React.useContext(CarouselContext)
  if (!state) throw new Error("轮播子组件需要放在 Carousel 内。")
  return state
}

function Carousel({
  orientation = "horizontal",
  opts,
  plugins,
  setApi,
  children,
  className,
  onKeyDown,
  ...props
}: CarouselProps) {
  const vertical = orientation === "vertical"
  const [viewportRef, api] = useEmblaCarousel({ ...opts, axis: vertical ? "y" : "x" }, plugins)
  const [canScrollPrev, setCanScrollPrev] = React.useState(false)
  const [canScrollNext, setCanScrollNext] = React.useState(false)

  React.useEffect(() => {
    if (api) setApi?.(api)
  }, [api, setApi])

  React.useEffect(() => {
    if (!api) return
    function syncButtons(current: CarouselApi) {
      setCanScrollPrev(current.canScrollPrev())
      setCanScrollNext(current.canScrollNext())
    }
    syncButtons(api)
    api.on("select", syncButtons).on("reInit", syncButtons)
    return () => {
      api.off("select", syncButtons).off("reInit", syncButtons)
    }
  }, [api])

  function handleKeyDown(event: React.KeyboardEvent<HTMLDivElement>) {
    onKeyDown?.(event)
    // 幻灯片里的表单和其他控件保留自己的方向键语义。
    if (event.defaultPrevented || !api || event.altKey || event.ctrlKey || event.metaKey)
      return
    if (
      event.target !== event.currentTarget &&
      !(event.target as Element).closest("[data-carousel-control]")
    )
      return
    const rtl = opts?.direction === "rtl"
    let previous = rtl ? "ArrowRight" : "ArrowLeft"
    let next = rtl ? "ArrowLeft" : "ArrowRight"
    if (vertical) {
      previous = "ArrowUp"
      next = "ArrowDown"
    }
    if (event.key !== previous && event.key !== next) return
    event.preventDefault()
    if (event.key === previous) api.scrollPrev()
    else api.scrollNext()
  }

  return (
    <CarouselContext.Provider
      value={{ viewportRef, api, vertical, canScrollPrev, canScrollNext }}
    >
      <div
        data-slot="carousel"
        role="region"
        aria-roledescription="轮播"
        dir={opts?.direction}
        tabIndex={0}
        className={cn(
          "relative outline-none focus-visible:ring-2 focus-visible:ring-ring",
          className
        )}
        onKeyDown={handleKeyDown}
        {...props}
      >
        {children}
      </div>
    </CarouselContext.Provider>
  )
}

function CarouselContent({ className, ...props }: React.ComponentProps<"div">) {
  const { viewportRef, vertical } = useCarousel()
  return (
    <div ref={viewportRef} data-slot="carousel-content" className="overflow-hidden">
      <div
        className={cn("flex", vertical ? "-mt-4 flex-col" : "-ms-4", className)}
        {...props}
      />
    </div>
  )
}

function CarouselItem({ className, ...props }: React.ComponentProps<"div">) {
  const { vertical } = useCarousel()
  return (
    <div
      data-slot="carousel-item"
      role="group"
      aria-roledescription="幻灯片"
      className={cn(
        "min-w-0 shrink-0 grow-0 basis-full",
        vertical ? "pt-4" : "ps-4",
        className
      )}
      {...props}
    />
  )
}

function CarouselPrevious({
  className,
  children,
  ...props
}: React.ComponentProps<typeof Button>) {
  const { vertical, api, canScrollPrev } = useCarousel()
  return (
    <Button
      data-slot="carousel-previous"
      data-carousel-control=""
      variant="outline"
      size="icon"
      aria-label="上一张"
      disabled={!canScrollPrev}
      onClick={() => api?.scrollPrev()}
      className={cn(
        "absolute rounded-full",
        vertical
          ? "-top-12 left-1/2 -translate-x-1/2 rotate-90"
          : "-start-12 top-1/2 -translate-y-1/2 rtl:rotate-180",
        className
      )}
      {...props}
    >
      {children ?? <ArrowLeftIcon aria-hidden />}
    </Button>
  )
}

function CarouselNext({ className, children, ...props }: React.ComponentProps<typeof Button>) {
  const { vertical, api, canScrollNext } = useCarousel()
  return (
    <Button
      data-slot="carousel-next"
      data-carousel-control=""
      variant="outline"
      size="icon"
      aria-label="下一张"
      disabled={!canScrollNext}
      onClick={() => api?.scrollNext()}
      className={cn(
        "absolute rounded-full",
        vertical
          ? "-bottom-12 left-1/2 -translate-x-1/2 rotate-90"
          : "-end-12 top-1/2 -translate-y-1/2 rtl:rotate-180",
        className
      )}
      {...props}
    >
      {children ?? <ArrowRightIcon aria-hidden />}
    </Button>
  )
}

export {
  type CarouselApi,
  Carousel,
  CarouselContent,
  CarouselItem,
  CarouselPrevious,
  CarouselNext,
}
