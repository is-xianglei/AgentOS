import {
  assemble,
  type AssembleOptions,
  type Crew,
} from "@bokijonovm/cursorcrew";

const viewAttribute = "data-agentos-preview-view";
const regionAttribute = "data-agentos-preview-id";
const revisionAttribute = "data-agentos-preview-revision";
const maskAttribute = "data-agentos-preview-masked";
const identifier = /^[A-Za-z0-9_.-]{1,64}$/;
const maxRegions = 64;
// 宿主确认构建和正式播放各自有超时保护，防止中断时残留遮罩。
const prepareTimeoutMs = 60000;
const playTimeoutMs = 60000;
const followScroll = true;
const crewOptions: AssembleOptions = {
  agents: 6,
  duration: 0,
  speed: 1.5,
  typing: "auto",
  maxTasks: 250,
  labels: true,
  actions: true,
  trigger: "immediate",
  autoplay: true,
  cleanup: true,
  zIndex: 2147483000,
  reducedMotion: "respect",
};
const crewClass = "cc-layer";
const crewStyleId = "cursorcrew-css";

interface Region {
  id: string;
  revision: number;
}

interface Target extends Region {
  element: HTMLElement;
}

interface Plan {
  id: string;
  view: string;
  targets: Target[];
  controller: AbortController;
  masks: Map<HTMLElement, string | null>;
  style?: HTMLStyleElement;
  timer?: ReturnType<typeof setTimeout>;
  overlay?: HTMLElement;
  crew?: Crew;
  crewStyle?: HTMLElement | null;
  playing: boolean;
}

type Status = "completed" | "skipped" | "cancelled";
type Send = (data: Record<string, unknown>) => void;

function validIdentifier(value: unknown): value is string {
  return typeof value === "string" && identifier.test(value);
}

function validRevision(value: unknown): value is number {
  return typeof value === "number" && Number.isSafeInteger(value) && value > 0;
}

function readRegions() {
  const views = document.querySelectorAll(`[${viewAttribute}]`);
  if (views.length !== 1) return;

  const root = views[0];
  const view = root.getAttribute(viewAttribute);
  if (!validIdentifier(view)) return;

  const elements = root.querySelectorAll(`[${regionAttribute}]`);
  if (elements.length > maxRegions || root.hasAttribute(regionAttribute)) {
    return;
  }

  const regions = new Map<string, Target>();
  for (const element of elements) {
    if (
      !(element instanceof HTMLElement) || element.parentElement?.closest(
        `[${regionAttribute}]`,
      )
    ) return;

    const id = element.getAttribute(regionAttribute);
    const rawRevision = element.getAttribute(revisionAttribute);
    if (
      !validIdentifier(id) || !rawRevision ||
      !/^[1-9]\d{0,15}$/.test(rawRevision)
    ) return;

    const revision = Number(rawRevision);
    if (!validRevision(revision) || regions.has(id)) return;
    regions.set(id, { id, revision, element });
  }
  const viewport = root.closest<HTMLElement>("#application-scroll-viewport") ??
    document.scrollingElement;
  if (viewport) return { view, regions, viewport };
}

function scrollBounds(viewport: Element) {
  const documentScroll = viewport === document.scrollingElement;
  const rect = viewport.getBoundingClientRect();
  const top = documentScroll ? 0 : Math.max(0, rect.top + viewport.clientTop);
  const left = documentScroll
    ? 0
    : Math.max(0, rect.left + viewport.clientLeft);
  const bottom = documentScroll ? innerHeight : Math.min(
    innerHeight,
    rect.top + viewport.clientTop + viewport.clientHeight,
  );
  const right = documentScroll ? innerWidth : Math.min(
    innerWidth,
    rect.left + viewport.clientLeft + viewport.clientWidth,
  );
  const limit = Math.max(0, viewport.scrollHeight - viewport.clientHeight);
  return { viewport, top, left, bottom, right, limit };
}

type Bounds = ReturnType<typeof scrollBounds>;

// 应用主视口下方的内容可以随光标滚入。内嵌表格、侧栏等仍只展示它们自己的可见部分。
function drawableRect(element: HTMLElement, bounds: Bounds) {
  if (!element.isConnected) return;
  const style = getComputedStyle(element);
  if (style.visibility !== "visible" || Number(style.opacity) === 0) return;
  // 关闭的详情、滚动容器和被隐藏的祖先仍可能给后代留下布局矩形。
  if (
    typeof element.checkVisibility === "function" &&
    !element.checkVisibility({
      opacityProperty: true,
      visibilityProperty: true,
    })
  ) return;
  const rect = element.getBoundingClientRect();
  let { top, right, bottom, left } = rect;
  for (
    let parent = element.parentElement;
    parent && parent !== bounds.viewport && parent !== document.body;
    parent = parent.parentElement
  ) {
    const parentStyle = getComputedStyle(parent);
    if (
      parentStyle.overflowX === "visible" && parentStyle.overflowY === "visible"
    ) continue;
    const edge = parent.getBoundingClientRect();
    if (parentStyle.overflowX !== "visible") {
      left = Math.max(left, edge.left);
      right = Math.min(right, edge.right);
    }
    if (parentStyle.overflowY !== "visible") {
      top = Math.max(top, edge.top);
      bottom = Math.min(bottom, edge.bottom);
    }
  }
  const x = Math.max(bounds.left, left);
  const y = Math.max(bounds.top, top);
  const width = Math.min(bounds.right, right) - x;
  const remaining = bounds.limit - bounds.viewport.scrollTop;
  const height = Math.min(bounds.bottom + remaining, bottom) - y;
  if (width < 2 || height < 2) return;
  return { x, y, width, height };
}

function restoreAttribute(
  element: Element,
  name: string,
  original: string | null,
) {
  if (original === null) element.removeAttribute(name);
  else element.setAttribute(name, original);
}

function removeMask(plan: Plan, element: HTMLElement) {
  if (!plan.masks.has(element)) return;
  const previous = plan.masks.get(element) ?? null;
  if (element.getAttribute(maskAttribute) === plan.id) {
    restoreAttribute(element, maskAttribute, previous);
  }
  // 在等待确认时，页面可能用带有同一遮罩的副本替换原节点。
  if (!element.isConnected) {
    const id = element.getAttribute(regionAttribute);
    for (
      const replacement of document.querySelectorAll(
        `[${maskAttribute}="${plan.id}"]`,
      )
    ) {
      if (replacement.getAttribute(regionAttribute) === id) {
        restoreAttribute(replacement, maskAttribute, previous);
      }
    }
  }
  plan.masks.delete(element);
}

// 不复制会运行脚本、嵌入文档、重启媒体或持有敏感状态的区域。
// 在 cloneNode 之前检查自定义元素，避免触发其构造和连接回调。
function canCopy(element: HTMLElement) {
  if (element.matches('[data-assemble="skip"]')) return false;
  const forbidden = [
    "script",
    "link",
    "base",
    "meta",
    "template",
    "iframe",
    "object",
    "embed",
    "audio",
    "video",
    "picture",
    "source",
    "canvas",
    "foreignObject",
    "animate",
    "set",
    "animateMotion",
    "animateTransform",
    "dialog",
    "[is]",
    "[autofocus]",
    "[contenteditable]",
    'input[type="password"]',
    'input[type="file"]',
    'input[type="radio"]',
  ].join(",");
  if (
    element.matches("style") || element.matches(forbidden) ||
    element.querySelector(forbidden)
  ) {
    return false;
  }
  for (const node of [element, ...element.querySelectorAll("*")]) {
    if (node.localName.includes("-") || node.shadowRoot) return false;
    if (node.getAttributeNames().some((name) => /^on/i.test(name))) {
      return false;
    }
    if (
      node instanceof HTMLImageElement && (!node.complete || !node.naturalWidth)
    ) return false;
  }
  return true;
}

// 在隔离副本中拆分文字，保留 React 正在使用的节点、表单归属和事件绑定。
function copyRegion(element: HTMLElement, bounds: Bounds) {
  const clip = drawableRect(element, bounds);
  if (!clip || !canCopy(element)) return;
  const rect = element.getBoundingClientRect();
  const copy = element.cloneNode(true) as HTMLElement;
  const sources = [element, ...element.querySelectorAll("*")];
  const copies = [copy, ...copy.querySelectorAll("*")];
  for (const [index, node] of copies.entries()) {
    // 图表组件会内嵌主题样式。副本已读取计算样式，不向文档重复插入样式表。
    if (node.localName === "style") {
      node.remove();
      continue;
    }
    for (
      const key of [
        "id",
        "name",
        "form",
        "for",
        "tabindex",
        "accesskey",
        "data-assemble-pending",
        viewAttribute,
        regionAttribute,
        revisionAttribute,
        maskAttribute,
      ]
    ) node.removeAttribute(key);
    // 保持原有选择器和继承样式的布局结果，避免依赖副本的祖先或重复 ID。
    if (!(node instanceof HTMLElement || node instanceof SVGElement)) continue;
    const source = sources[index];
    const computed = getComputedStyle(source);
    for (const key of computed) {
      if (key === "visibility" || key.startsWith("--")) continue;
      node.style.setProperty(key, computed.getPropertyValue(key));
    }
    node.style.animation = "none";
    node.style.transition = "none";
    node.style.pointerEvents = "none";
    // CursorCrew 会主动把打字目标设为可见，动作标签也会包含文本。
    // 仅保留不可见子树的布局占位，不把其内容交给扫描器。
    if (
      source !== element && source instanceof HTMLElement &&
      computed.display !== "contents" && !drawableRect(source, bounds)
    ) {
      node.replaceChildren();
      node.setAttribute("data-assemble", "skip");
      node.style.setProperty("visibility", "hidden", "important");
    } else if (node.getAttribute("data-assemble") === "skip") {
      node.style.visibility = "visible";
    }
  }
  const frame = document.createElement("div");
  Object.assign(frame.style, {
    position: "absolute",
    overflow: "hidden",
    contain: "paint",
    left: `${clip.x}px`,
    top: `${clip.y}px`,
    width: `${clip.width}px`,
    height: `${clip.height}px`,
  });
  Object.assign(copy.style, {
    boxSizing: "border-box",
    position: "absolute",
    margin: "0",
    transform: "none",
    inset: "auto",
    left: `${rect.left - clip.x}px`,
    top: `${rect.top - clip.y}px`,
    width: `${rect.width}px`,
    height: `${rect.height}px`,
  });
  frame.append(copy);
  return frame;
}

// 这个浮层由 CursorCrew 按文档坐标创建。将它和页面副本置于同一个裁剪窗口，
// 无论滚动的是模板 ScrollArea 还是文档，两者每帧都只移动同一段距离。
function followDrawing(
  bounds: Bounds,
  scene: HTMLElement,
  layer: HTMLElement,
  signal: AbortSignal,
  stop: () => void,
) {
  const { viewport, top, bottom, limit } = bounds;
  const height = bottom - top;
  const start = viewport.scrollTop;
  const left = viewport.scrollLeft;
  let expected = start;
  let destination = start;
  let last = performance.now();
  const agents = Array.from(
    layer.querySelectorAll<HTMLElement>(".cc-agent"),
    (element) => ({
      element,
      tag: element.querySelector<HTMLElement>(".cc-tag"),
    }),
  );
  for (const { tag } of agents) {
    if (tag) {
      tag.style.maxWidth = `${
        Math.min(235, bounds.right - bounds.left - 12)
      }px`;
    }
  }
  // 大卡片先画边框、再写内部文字。用下一处尚未开画的起点约束滚动，
  // 防止跨屏外框的右下角把整页直接带到底部。
  const pending = Array.from(
    layer.querySelectorAll<HTMLElement>(".cc-draw"),
    (box) => ({
      box,
      y: box.getBoundingClientRect().top - top + start,
    }),
  ).sort((a, b) => a.y - b.y);
  let next = 0;

  // scroll 异步派发，不能用仅在 scrollTo 调用期间有效的标志。
  function movedByUser() {
    return Math.abs(viewport.scrollTop - expected) > 1 ||
      viewport.scrollLeft !== left;
  }
  document.addEventListener("scroll", (event) => {
    const target = event.target === document
      ? document.scrollingElement
      : event.target;
    if (target !== viewport || movedByUser()) stop();
  }, { signal, passive: true, capture: true });

  return () => {
    if (signal.aborted) return;
    if (movedByUser()) {
      stop();
      return;
    }
    let highest = Infinity;
    let lowest = 0;
    const labels = [];
    for (const { element, tag } of agents) {
      if (element.style.visibility === "hidden") continue;
      const rect = element.getBoundingClientRect();
      const y = rect.top - top;
      // 窄屏边缘优先把标签放到另一侧。读完所有坐标后再写样式。
      if (tag) {
        const width = tag.offsetWidth;
        const space = bounds.right - rect.left - width - 6;
        const x = space >= 14
          ? 14
          : Math.max(bounds.left + 6 - rect.left, -width - 14);
        labels.push({ tag, x, y: y > height - 44 ? -32 : 18 });
      }
      if (tag?.getAttribute("data-action")?.startsWith("done")) continue;
      highest = Math.min(highest, y);
      lowest = Math.max(lowest, y);
    }
    for (const { tag, x, y } of labels) {
      tag.style.left = `${x}px`;
      tag.style.top = `${y}px`;
    }
    if (!followScroll || expected >= limit) return;
    // 尽量保留上方正在绘制的光标。相距超过一屏时单向下滚，避免反复跳动。
    if (lowest > height * 0.82) {
      const preferred = Math.min(lowest - height * 0.63, highest - 24);
      const shift = Math.max(preferred, lowest - height * 0.91);
      while (
        next < pending.length && parseFloat(pending[next].box.style.width) > 0
      ) {
        next++;
      }
      const ahead = next < pending.length
        ? pending[next].y - height * 0.24
        : limit;
      destination = Math.max(
        destination,
        Math.min(limit, ahead, expected + shift),
      );
    }
    const now = performance.now();
    const elapsed = Math.min(now - last, 50);
    last = now;
    const gap = destination - expected;
    if (gap < 1) return;
    const step = Math.max(1, gap * (1 - Math.exp(-elapsed / 95)));
    viewport.scrollTo({ top: expected + step, behavior: "instant" });
    expected = viewport.scrollTop;
    scene.style.transform = `translateY(${start - expected}px)`;
  };
}

function startCrew(current: Plan, stop: () => void) {
  const latest = readRegions();
  if (!latest || latest.view !== current.view) return;
  const bounds = scrollBounds(latest.viewport);
  const pieces = document.createElement("div");
  Object.assign(pieces.style, { position: "absolute", inset: "0" });

  // 先一起解除遮罩并读取布局，再一次性挂载副本，避免反复触发布局计算。
  for (const element of current.masks.keys()) removeMask(current, element);
  for (const { id, revision, element } of current.targets) {
    const region = latest.regions.get(id);
    if (region?.element !== element || region.revision !== revision) continue;
    const copy = copyRegion(element, bounds);
    if (!copy) continue;
    pieces.append(copy);
    current.masks.set(element, element.getAttribute(maskAttribute));
  }
  if (!pieces.childElementCount) return;
  for (const element of current.masks.keys()) {
    element.setAttribute(maskAttribute, current.id);
  }

  const overlay = document.createElement("div");
  current.overlay = overlay;
  overlay.inert = true;
  overlay.setAttribute("aria-hidden", "true");
  Object.assign(overlay.style, {
    position: "fixed",
    inset: "0",
    overflow: "hidden",
    pointerEvents: "none",
    zIndex: String(crewOptions.zIndex),
    clipPath: `inset(${bounds.top}px ${innerWidth - bounds.right}px ${
      innerHeight - bounds.bottom
    }px ${bounds.left}px)`,
  });
  const scene = document.createElement("div");
  Object.assign(scene.style, { position: "absolute", inset: "0" });
  scene.append(pieces);
  overlay.append(scene);
  document.body.append(overlay);

  const existing = new Set(document.body.children);
  const existingStyle = document.getElementById(crewStyleId);
  let follow: (() => void) | undefined;
  try {
    current.crew = assemble(pieces, {
      ...crewOptions,
      onProgress(progress) {
        if (progress < 1) follow?.();
      },
    });
  } finally {
    // 库可能在返回控制器前抛错。只接管本次调用创建的浮层和样式。
    if (!existingStyle) {
      current.crewStyle = document.getElementById(crewStyleId);
    }
    for (const layer of Array.from(document.body.children)) {
      if (existing.has(layer) || !layer.classList.contains(crewClass)) continue;
      if (!current.crew || !(layer instanceof HTMLElement)) {
        layer.remove();
        continue;
      }
      const origin = layer.getBoundingClientRect();
      scene.append(layer);
      Object.assign(layer.style, {
        top: `${origin.top}px`,
        left: `${origin.left}px`,
        overflow: "visible",
      });
      follow = followDrawing(
        bounds,
        scene,
        layer,
        current.controller.signal,
        stop,
      );
    }
  }
  return current.crew;
}

/** 开发预览专属的客户端。端口关闭时由运行时负责释放。 */
export function createPreviewAnimator(postMessage: Send) {
  const reducedMotion = matchMedia("(prefers-reduced-motion: reduce)");
  let plan: Plan | undefined;
  let closed = false;
  let rendered = false;
  let acceptedPlan = false;

  function send(data: Record<string, unknown>) {
    if (!closed) postMessage({ protocolVersion: 1, ...data });
  }

  function end(status?: Status) {
    const current = plan;
    if (!current) return;
    plan = undefined;
    current.controller.abort();
    clearTimeout(current.timer);
    try {
      current.crew?.destroy();
    } finally {
      current.overlay?.remove();
      current.crewStyle?.remove();
      for (const element of current.masks.keys()) removeMask(current, element);
      current.style?.remove();
    }
    if (status && !closed) {
      send({ kind: "preview:finished", planId: current.id, status });
    }
  }

  function describe(requestId: string) {
    const current = readRegions();
    const response = { kind: "preview:manifest", requestId };
    if (!current) {
      send(response);
      return;
    }
    const regions = [...current.regions.values()].map(({ id, revision }) => ({
      id,
      revision,
    }));
    send({ ...response, view: current.view, regions });
  }

  function prepare(planId: string, message: Record<string, unknown>) {
    const reply = (targetIds: string[]) =>
      send({ kind: "preview:prepared", planId, targetIds });
    if (plan?.id === planId) {
      reply(plan.targets.map(({ id }) => id));
      return;
    }
    if (acceptedPlan) {
      reply([]);
      return;
    }

    const requested = message.targets;
    if (
      !Array.isArray(requested) || requested.length > maxRegions ||
      document.hidden || reducedMotion.matches
    ) {
      reply([]);
      return;
    }
    const available = readRegions();
    if (!available || available.view !== message.view) {
      reply([]);
      return;
    }

    const revisions = new Map<string, number>();
    for (const item of requested) {
      if (
        typeof item !== "object" || item === null ||
        !validIdentifier(item.id) ||
        !validRevision(item.revision) ||
        (item.effect !== "reveal" && item.effect !== "highlight") ||
        revisions.has(item.id)
      ) {
        reply([]);
        return;
      }
      revisions.set(item.id, item.revision);
    }

    const bounds = scrollBounds(available.viewport);
    const targets: Target[] = [];
    for (const region of available.regions.values()) {
      if (revisions.get(region.id) !== region.revision) continue;
      if (!drawableRect(region.element, bounds) || !canCopy(region.element)) {
        continue;
      }
      targets.push(region);
    }
    if (targets.length === 0) {
      reply([]);
      return;
    }

    const current: Plan = {
      id: planId,
      view: available.view,
      targets,
      controller: new AbortController(),
      masks: new Map(),
      playing: false,
    };
    plan = current;
    try {
      for (const target of targets) {
        current.masks.set(
          target.element,
          target.element.getAttribute(maskAttribute),
        );
        target.element.setAttribute(maskAttribute, planId);
      }
      const style = document.createElement("style");
      current.style = style;
      // 透明遮罩保留原控件的命中测试，首次点击即可中断动画并操作应用。
      style.textContent =
        `[${maskAttribute}="${planId}"] { opacity: 0 !important; transition: none !important }`;
      document.head.append(style);
      const { signal } = current.controller;
      reducedMotion.addEventListener("change", () => {
        if (reducedMotion.matches) end("cancelled");
      }, { signal });
      document.addEventListener("visibilitychange", () => {
        if (document.hidden) end("cancelled");
      }, { signal });
      globalThis.addEventListener("pagehide", () => end("cancelled"), {
        signal,
      });
      current.timer = setTimeout(() => end("skipped"), prepareTimeoutMs);
    } catch {
      end();
      reply([]);
      return;
    }
    acceptedPlan = true;
    reply(targets.map(({ id }) => id));
  }

  function play(current: Plan) {
    if (current.playing) return;
    if (document.hidden || reducedMotion.matches) {
      end("skipped");
      return;
    }
    current.playing = true;
    clearTimeout(current.timer);
    current.timer = setTimeout(() => end("cancelled"), playTimeoutMs);
    const { signal } = current.controller;
    const stop = () => end("cancelled");
    for (
      const event of ["resize", "pointerdown", "keydown", "focusin"]
    ) {
      globalThis.addEventListener(event, stop, {
        signal,
        passive: true,
        capture: true,
      });
    }
    try {
      const crew = startCrew(current, stop);
      if (!crew) {
        end("skipped");
        return;
      }
      // 清单仅在播放前读取一次。目标被替换、删除或进入其他版本时撤去过期副本。
      const observer = new MutationObserver((records) => {
        if (
          records.every((record) => current.overlay?.contains(record.target))
        ) return;
        for (const { id, revision, element } of current.targets) {
          if (!current.masks.has(element)) continue;
          const root = element.closest(`[${viewAttribute}]`);
          if (
            !element.isConnected ||
            element.getAttribute(regionAttribute) !== id ||
            element.getAttribute(revisionAttribute) !== String(revision) ||
            root?.getAttribute(viewAttribute) !== current.view
          ) {
            stop();
            return;
          }
        }
      });
      observer.observe(document.documentElement, {
        childList: true,
        subtree: true,
        attributeFilter: [viewAttribute, regionAttribute, revisionAttribute],
      });
      signal.addEventListener("abort", () => observer.disconnect(), {
        once: true,
      });
      void crew.finished.then(() => {
        if (!signal.aborted) end("completed");
      });
    } catch {
      end("skipped");
    }
  }

  return {
    markRendered() {
      if (rendered || closed) return;
      rendered = true;
      send({ kind: "preview:hello", animationVersion: 1 });
    },
    receive(message: Record<string, unknown>): boolean {
      if (!rendered || closed || typeof message.kind !== "string") return false;
      if (message.kind === "preview:describe") {
        if (validIdentifier(message.requestId)) describe(message.requestId);
        return true;
      }
      switch (message.kind) {
        case "preview:prepare":
          if (validIdentifier(message.planId)) prepare(message.planId, message);
          return true;
        case "preview:play":
          if (plan && message.planId === plan.id) play(plan);
          return true;
        case "preview:cancel":
          if (plan && message.planId === plan.id) end("cancelled");
          return true;
      }
      return false;
    },
    close() {
      closed = true;
      end();
    },
  };
}
