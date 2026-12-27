// 只同步文档滚动范围和位置。输入、焦点、滚轮及触摸仍由沙箱页面处理。
;(() => {
  if (window.parent === window) return
  let disconnect

  window.addEventListener("message", (event) => {
    if (
      event.source !== window.parent ||
      event.data?.type !== "agentos:preview-scroll-connect" ||
      event.ports.length !== 1
    )
      return

    const root = document.scrollingElement
    if (!root) return
    disconnect?.()
    const port = event.ports[0]
    const style = document.createElement("style")
    style.textContent =
      "html{scrollbar-width:none}html::-webkit-scrollbar{display:none}"
    document.head.append(style)

    let sequence = 0
    let frame
    let previous
    function report() {
      frame = undefined
      // iframe 和宿主视口可能有不同的像素取整，传递实际可滚动的距离。
      const current = {
        sequence,
        maxLeft: Math.max(0, root.scrollWidth - window.innerWidth),
        maxTop: Math.max(0, root.scrollHeight - window.innerHeight),
        left: window.scrollX,
        top: window.scrollY,
      }
      if (
        previous &&
        Object.keys(current).every((key) => previous[key] === current[key])
      )
        return
      previous = current
      port.postMessage(current)
    }
    function schedule() {
      if (frame === undefined) frame = requestAnimationFrame(report)
    }

    const observer = new ResizeObserver(schedule)
    observer.observe(document.body)
    observer.observe(root)
    // 子元素横向溢出时，文档本身的布局宽度可能不变。
    const mutations = new MutationObserver(schedule)
    mutations.observe(document.body, {
      childList: true,
      subtree: true,
      attributes: true,
      characterData: true,
    })
    window.addEventListener("resize", schedule)
    window.addEventListener("scroll", schedule, { passive: true })
    function close() {
      observer.disconnect()
      mutations.disconnect()
      window.removeEventListener("resize", schedule)
      window.removeEventListener("scroll", schedule)
      if (frame !== undefined) cancelAnimationFrame(frame)
      style.remove()
      port.onmessage = null
      port.close()
      disconnect = undefined
    }
    disconnect = close
    port.onmessage = ({ data }) => {
      if (data === null) {
        close()
        return
      }
      if (
        !Number.isSafeInteger(data?.sequence) ||
        data.sequence <= sequence ||
        !Number.isFinite(data.left) ||
        !Number.isFinite(data.top)
      )
        return
      sequence = data.sequence
      window.scrollTo({ left: data.left, top: data.top, behavior: "instant" })
      schedule()
    }
    schedule()
  })
})()
