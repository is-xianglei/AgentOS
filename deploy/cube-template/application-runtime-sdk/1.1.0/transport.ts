import { disconnected, RuntimeError } from "./errors.ts";
import { createPreviewAnimator } from "./preview-animation.ts";
import type {
  Method,
  Payload,
  RequestOptions,
  RuntimeCapabilities,
  RuntimeIdentity,
  RuntimeStatus,
} from "./types.ts";
import { UICommands } from "./ui.ts";

const protocolVersion = 1;

// 私有部署可能从局域网 HTTP 打开，浏览器此时只提供 getRandomValues。
function newRequestId() {
  if (typeof crypto.randomUUID === "function") return crypto.randomUUID();
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6]! & 0x0f) | 0x40;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, "0")).join("");
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)]
    .join("-");
}

export function object(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function validJson(value: unknown, depth = 0): boolean {
  if (depth > 24) return false;
  if (value === null || typeof value === "string" || typeof value === "boolean") return true;
  if (typeof value === "number") return Number.isFinite(value);
  if (Array.isArray(value)) return value.every((item) => validJson(item, depth + 1));
  if (!object(value) || Object.getPrototypeOf(value) !== Object.prototype) return false;
  return Object.values(value).every((item) => validJson(item, depth + 1));
}

function validMessage(value: unknown): value is Record<string, unknown> {
  if (!object(value) || !validJson(value)) return false;
  const previewMessage = typeof value.kind === "string" &&
    value.kind.startsWith("preview:");
  const limit = previewMessage ? 16 * 1024 : 4 * 1024 * 1024;
  return new TextEncoder().encode(JSON.stringify(value)).length <= limit;
}

export function unsupported() {
  return new RuntimeError("runtime_protocol_unsupported", "应用运行协议版本不兼容");
}

export function waitFor<T>(
  options: RequestOptions,
  register: (resolve: (value: T) => void, reject: (reason: unknown) => void) => () => void,
): Promise<T> {
  const { signal, timeoutMs = 30000 } = options;
  if (signal?.aborted) return Promise.reject(signal.reason);
  if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
    return Promise.reject(new RangeError("超时时间必须为正数"));
  }
  let cleanup: () => void;
  let abort: () => void;
  let timer: ReturnType<typeof setTimeout>;
  return new Promise<T>((resolve, reject) => {
    abort = () => reject(signal?.reason);
    timer = setTimeout(() => {
      reject(new RuntimeError("runtime_timeout", "等待应用运行时响应超时", true));
    }, timeoutMs);
    signal?.addEventListener("abort", abort, { once: true });
    cleanup = register(resolve, reject);
  }).finally(() => {
    clearTimeout(timer);
    signal?.removeEventListener("abort", abort);
    cleanup?.();
  });
}

type ResponseHandler = (response: Record<string, unknown>) => void;
type StatusHandler = (status: RuntimeStatus) => void;

export class Transport {
  private pending = new Map<string, ResponseHandler>();
  private listeners = new Set<StatusHandler>();
  private status: RuntimeStatus = "connecting";
  private preview?: ReturnType<typeof createPreviewAnimator>;
  commands?: UICommands;
  identity?: RuntimeIdentity;
  capabilities?: RuntimeCapabilities;

  constructor(
    private port: MessagePort,
    private nonce: string,
    private initialized: () => void,
    private disconnected: (error: RuntimeError) => void,
  ) {
    port.onmessage = (event) => this.receive(event.data);
    port.onmessageerror = () => this.close();
    port.postMessage({ protocolVersion, kind: "ready", nonce });
  }

  request<T>(method: Method, payload: object, options: RequestOptions = {}): Promise<T> {
    if (this.status === "disconnected") return Promise.reject(disconnected());
    const requestId = newRequestId();
    const message = { protocolVersion, kind: "request", method, payload, requestId };
    if (!validMessage(message)) {
      return Promise.reject(new RuntimeError("invalid_payload", "应用请求格式或大小不正确"));
    }
    return waitFor<T>(options, (resolve, reject) => {
      this.pending.set(requestId, (response) => {
        if (response.ok === true && "result" in response) {
          resolve(response.result as T);
        } else if (object(response.error)) {
          const { code, message, retryable } = response.error;
          reject(new RuntimeError(String(code), String(message), retryable === true));
        } else {
          reject(disconnected());
        }
      });
      try {
        this.port.postMessage(message);
      } catch {
        reject(disconnected());
      }
      return () => this.pending.delete(requestId);
    });
  }

  onStatusChange(listener: StatusHandler) {
    this.listeners.add(listener);
    listener(this.status);
    return () => this.listeners.delete(listener);
  }

  markPreviewRendered(): void {
    this.preview?.markRendered();
  }

  private receive(data: unknown) {
    if (!validMessage(data) || this.status === "disconnected") return;
    if (data.protocolVersion !== protocolVersion) return this.close(unsupported());
    if (data.kind === "close") return this.close();
    if (this.status === "connecting") {
      if (data.kind !== "runtime:init" || data.nonce !== this.nonce) return;
      const { identity, capabilities } = data;
      if (
        !object(identity) || !object(capabilities) ||
        identity.protocolVersion !== protocolVersion || identity.sdkVersion !== "1.1.0" ||
        !Array.isArray(identity.ontologies) || !Array.isArray(capabilities.ontologies) ||
        !Array.isArray(capabilities.uiCommands) || !Array.isArray(capabilities.issues) ||
        !capabilities.uiCommands.every((item) => object(item) && typeof item.name === "string")
      ) {
        return this.close(unsupported());
      }
      this.identity = identity as unknown as RuntimeIdentity;
      this.capabilities = capabilities as unknown as RuntimeCapabilities;
      this.commands = new UICommands(this.capabilities);
      this.status = this.capabilities.issues.length ? "degraded" : "ready";
      if (this.identity.mode === "development") {
        this.preview = createPreviewAnimator((message) => this.port.postMessage(message));
      }
      this.initialized();
      return;
    }
    if (typeof data.kind === "string" && data.kind.startsWith("preview:")) {
      this.preview?.receive(data);
      return;
    }
    if (data.kind === "response" && typeof data.requestId === "string") {
      this.pending.get(data.requestId)?.(data);
    }
    if (
      data.kind === "command" && typeof data.commandId === "string" &&
      typeof data.command === "string" && object(data.payload)
    ) {
      const { commandId, command, payload } = data;
      this.commands?.execute(commandId, command, payload as Payload).then((result) => {
        if (this.status === "disconnected") return;
        this.port.postMessage({ protocolVersion, kind: "command:result", commandId, ...result });
      });
    }
  }

  close(error = disconnected()) {
    if (this.status === "disconnected") return;
    this.status = "disconnected";
    this.preview?.close();
    this.port.close();
    this.commands?.clear();
    for (const receive of this.pending.values()) receive({ ok: false });
    this.pending.clear();
    this.disconnected(error);
    for (const listener of this.listeners) listener(this.status);
    this.listeners.clear();
  }
}
