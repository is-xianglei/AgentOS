import { assemble } from "@bokijonovm/cursorcrew";

const viewAttribute = "data-agentos-preview-view";
const regionAttribute = "data-agentos-preview-id";
const revisionAttribute = "data-agentos-preview-revision";
const maskAttribute = "data-agentos-preview-masked";
const identifier = /^[A-Za-z0-9_.-]{1,64}$/;
const maxRegions = 64;
// 每轮播放，最多 4 个区块，串行播放
const maxTargets = 4;
// 每轮播放上限，超时后立即显示剩余内容
const prepareTimeoutMs = 2000;
// Console 比较差异、准备动画的等待预算，最多 150 毫秒，超时就跳过动画
const playTimeoutMs = 5000;
// 单个区块的揭示或高亮
const targetDurationMs = 500;
const accent = "#6558e8";
const crewClass = "cc-layer";
const crewStyleId = "cursorcrew-css";
const crewStyles = ["visibility", "opacity", "clip-path", "-webkit-clip-path"];

interface Region {
  id: string;
  revision: number;
}

interface Target extends Region {
  effect: "reveal" | "highlight";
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
  stopEffect?: () => void;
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

  const regions = new Map<string, Region & { element: HTMLElement }>();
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
  return { view, regions };
}

function viewportRect(element: HTMLElement) {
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
    parent && parent !== document.body;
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
  const x = Math.max(0, left);
  const y = Math.max(0, top);
  const width = Math.min(innerWidth, right) - x;
  const height = Math.min(innerHeight, bottom) - y;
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
  restoreAttribute(element, maskAttribute, plan.masks.get(element) ?? null);
  plan.masks.delete(element);
}

function reveal(element: HTMLElement) {
  const previousMode = element.getAttribute("data-assemble");
  const previousPending = element.getAttribute("data-assemble-pending");
  const existingLayers = new Set(
    document.body.getElementsByClassName(crewClass),
  );
  const existingStyle = document.getElementById(crewStyleId);
  const hadInlineStyles = element.hasAttribute("style");
  const existingProperties = crewStyles.map((property) => ({
    property,
    value: element.style.getPropertyValue(property),
    priority: element.style.getPropertyPriority(property),
  }));
  const restore = () => {
    restoreAttribute(element, "data-assemble", previousMode);
    restoreAttribute(element, "data-assemble-pending", previousPending);
    if (!existingStyle) document.getElementById(crewStyleId)?.remove();
  };

  element.setAttribute("data-assemble", "block");
  try {
    const agents = [{ name: "Agent", color: accent }];
    const crew = assemble(element, {
      agents,
      duration: targetDurationMs / 1000,
      cleanup: true,
      labels: false,
      actions: false,
    });
    return {
      finished: crew.finished,
      stop: () => {
        crew.destroy();
        restore();
      },
    };
  } catch (error) {
    // 上游在返回控制器前会改变根节点的可见性并插入浮层。
    for (const { property, value, priority } of existingProperties) {
      element.style.setProperty(property, value, priority);
    }
    if (!hadInlineStyles && !element.getAttribute("style")) {
      element.removeAttribute("style");
    }
    for (
      const layer of Array.from(document.body.getElementsByClassName(crewClass))
    ) {
      if (!existingLayers.has(layer)) layer.remove();
    }
    restore();
    throw error;
  }
}

function highlight(rect: NonNullable<ReturnType<typeof viewportRect>>) {
  const layer = document.createElement("div");
  layer.setAttribute("aria-hidden", "true");
  Object.assign(layer.style, {
    position: "fixed",
    pointerEvents: "none",
    zIndex: "2147483000",
    boxSizing: "border-box",
    left: `${rect.x}px`,
    top: `${rect.y}px`,
    width: `${rect.width}px`,
    height: `${rect.height}px`,
    outline: `2px solid ${accent}`,
    borderRadius: "4px",
  });
  const cursor = document.createElement("div");
  Object.assign(cursor.style, {
    position: "absolute",
    left: "min(12px, 50%)",
    top: "min(8px, 50%)",
    width: "15px",
    height: "20px",
    backgroundColor: accent,
    clipPath:
      "polygon(0 0, 100% 56%, 53% 60%, 69% 92%, 48% 100%, 31% 66%, 0 89%)",
  });
  layer.append(cursor);
  document.body.append(layer);

  const options = { duration: targetDurationMs, easing: "ease-out" };
  try {
    const frame = layer.animate([{ opacity: 0 }, { opacity: 1, offset: 0.28 }, {
      opacity: 0,
    }], options);
    const pointer = cursor.animate(
      [{ transform: "translate(-8px, -8px)" }, {
        transform: "translate(0, 0)",
      }],
      options,
    );
    return {
      finished: Promise.allSettled([frame.finished, pointer.finished]),
      stop: () => {
        frame.cancel();
        pointer.cancel();
        layer.remove();
      },
    };
  } catch (error) {
    layer.remove();
    throw error;
  }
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
    current.stopEffect?.();
    for (const element of current.masks.keys()) removeMask(current, element);
    current.style?.remove();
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

    const effects = new Map<string, Pick<Target, "revision" | "effect">>();
    for (const item of requested) {
      if (
        typeof item !== "object" || item === null ||
        !validIdentifier(item.id) ||
        !validRevision(item.revision) ||
        (item.effect !== "reveal" && item.effect !== "highlight") ||
        effects.has(item.id)
      ) {
        reply([]);
        return;
      }
      effects.set(item.id, { revision: item.revision, effect: item.effect });
    }

    const targets: Target[] = [];
    for (const region of available.regions.values()) {
      const effect = effects.get(region.id);
      if (
        effect?.revision !== region.revision || !viewportRect(region.element)
      ) continue;
      targets.push({ ...region, effect: effect.effect });
      if (targets.length === maxTargets) break;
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
        if (target.effect !== "reveal") continue;
        current.masks.set(
          target.element,
          target.element.getAttribute(maskAttribute),
        );
        target.element.setAttribute(maskAttribute, planId);
      }
      if (current.masks.size > 0) {
        const style = document.createElement("style");
        current.style = style;
        style.textContent =
          `[${maskAttribute}="${planId}"] { opacity: 0 !important; visibility: hidden !important }`;
        document.head.append(style);
      }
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

  async function play(current: Plan) {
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
      const event of ["resize", "scroll", "pointerdown", "keydown", "focusin"]
    ) {
      globalThis.addEventListener(event, stop, {
        signal,
        passive: true,
        capture: true,
      });
    }
    let shown = false;
    try {
      for (const target of current.targets) {
        if (signal.aborted) return;
        removeMask(current, target.element);
        const latest = readRegions();
        const registered = latest?.regions.get(target.id);
        if (
          latest?.view !== current.view ||
          registered?.element !== target.element ||
          registered.revision !== target.revision
        ) continue;
        const rect = viewportRect(target.element);
        if (!rect) continue;
        const effect = target.effect === "reveal"
          ? reveal(target.element)
          : highlight(rect);
        current.stopEffect = effect.stop;
        await effect.finished;
        if (signal.aborted) return;
        effect.stop();
        current.stopEffect = undefined;
        shown = true;
      }
      end(shown ? "completed" : "skipped");
    } catch {
      if (!signal.aborted) end("skipped");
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
          if (plan && message.planId === plan.id) void play(plan);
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
