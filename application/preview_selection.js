// 仅在开发预览中按需启用。每次选择使用独立端口，不改变应用 SDK 的业务对象选择。
;(() => {
  if (window.parent === window) return
  let disconnect

  function describe(element) {
    const tag = Array.from(element.localName).slice(0, 64).join("")
    let selector = ""
    for (let node = element; node; node = node.parentElement) {
      if (node === document.body) {
        const path = "body > " + selector
        if (selector && path.length <= 1024) selector = path
        break
      }
      // 优先使用源码中的区域标记。未标注的旧页面按同级位置定位，不复制 URL 或任意属性。
      const region = node.getAttribute("data-agentos-preview-id")
      const view = node.getAttribute("data-agentos-preview-view")
      const anchor = region || view
      const anchored = anchor && /^[A-Za-z0-9_.-]{1,64}$/.test(anchor)
      let part
      if (anchored) {
        const attribute = region ? "data-agentos-preview-id" : "data-agentos-preview-view"
        part = '[' + attribute + '="' + anchor + '"]'
      } else {
        const index = Array.prototype.indexOf.call(node.parentElement.children, node) + 1
        part = CSS.escape(node.localName) + ":nth-child(" + index + ")"
      }
      const path = selector ? part + " > " + selector : part
      if (path.length > 1024) break
      selector = path
      if (anchored) break
    }

    // 不读取输入值、可编辑文本、子树 HTML 或隐藏字段。
    let label = element.getAttribute("aria-label") || element.getAttribute("alt")
    if (!label && !element.isContentEditable && !element.closest("input,textarea,select")) {
      for (const child of element.childNodes) {
        if (child.nodeType === Node.TEXT_NODE && child.textContent.trim()) {
          label = child.textContent
          break
        }
      }
    }
    const text = label?.slice(0, 1024).replace(/\s+/g, " ").trim() || tag
    return { tag, label: Array.from(text).slice(0, 120).join(""), selector: selector || tag }
  }

  window.addEventListener("message", (event) => {
    if (
      event.source !== window.parent ||
      event.data?.type !== "agentos:preview-selection-connect" ||
      event.ports.length !== 1
    ) return

    disconnect?.()
    const port = event.ports[0]
    const controller = new AbortController()
    const options = { capture: true, signal: controller.signal }
    const style = document.createElement("style")
    style.textContent =
      "*{cursor:crosshair!important}" +
      "[data-agentos-picking]{outline:2px solid #6558e8!important;outline-offset:-2px!important}"
    document.head.append(style)
    let highlighted

    function highlight(element) {
      highlighted?.removeAttribute("data-agentos-picking")
      highlighted = element
      highlighted?.setAttribute("data-agentos-picking", "")
    }
    function close() {
      controller.abort()
      highlight(null)
      style.remove()
      port.onmessage = null
      port.close()
      disconnect = undefined
    }
    function block(event) {
      event.preventDefault()
      event.stopImmediatePropagation()
    }
    function pick(event) {
      block(event)
      const target = event.target
      if (!(target instanceof Element) || !document.body.contains(target)) return
      port.postMessage({ type: "selected", element: describe(target) })
      close()
    }

    // 在应用组件之前拦截，避免点选按钮或链接时同时触发原有业务操作。
    for (const type of ["pointerdown", "mousedown", "mouseup", "auxclick"]) {
      window.addEventListener(type, block, options)
    }
    window.addEventListener("pointerup", (event) => {
      // 禁用的原生表单控件不会产生 click。
      if (event.button === 0 && event.target.matches?.(":disabled")) pick(event)
      else block(event)
    }, options)
    for (const type of ["pointerover", "focusin"]) {
      window.addEventListener(type, (event) => highlight(event.target), options)
    }
    window.addEventListener("pointerout", () => highlight(null), options)
    window.addEventListener("click", pick, options)
    window.addEventListener("keydown", (event) => {
      if (event.key === "Escape") {
        block(event)
        port.postMessage({ type: "cancelled" })
        close()
      } else if (event.key === "Enter" && event.target !== document.body) {
        pick(event)
      }
    }, options)
    disconnect = close
    port.onmessage = ({ data }) => {
      if (data === null) close()
    }
    port.postMessage({ type: "ready" })
  })
})()
