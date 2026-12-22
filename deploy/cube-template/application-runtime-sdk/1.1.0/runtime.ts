import { actionClient } from "./actions.ts";
import { pageContext } from "./context.ts";
import { dataClient } from "./data.ts";
import { RuntimeError } from "./errors.ts";
import { object, Transport, unsupported, waitFor } from "./transport.ts";
import type { RequestOptions } from "./types.ts";

function runtimeFor(transport: Transport) {
  const call = transport.request.bind(transport);
  const commands = transport.commands!;
  return {
    identity: transport.identity!,
    capabilities: transport.capabilities!,
    ontology(ontologyId: string) {
      return { ...dataClient(ontologyId, call), actions: actionClient(ontologyId, call) };
    },
    context: pageContext(call),
    ui: { onCommand: commands.onCommand.bind(commands) },
    onStatusChange: transport.onStatusChange.bind(transport),
    close: () => transport.close(),
  };
}

export type ApplicationRuntime = ReturnType<typeof runtimeFor>;

let connection: Transport | undefined;
let runtime: ApplicationRuntime | undefined;
let failure: RuntimeError | undefined;
let previewRendered = false;
type Waiter = (runtime?: ApplicationRuntime, error?: RuntimeError) => void;
const waiters = new Set<Waiter>();

function initialized() {
  runtime = runtimeFor(connection!);
  if (previewRendered) connection?.markPreviewRendered();
  for (const waiter of waiters) waiter(runtime);
}

function closed(error: RuntimeError) {
  connection = undefined;
  runtime = undefined;
  failure = error;
  for (const waiter of waiters) waiter(undefined, error);
}

// 受保护入口在宿主触发 iframe.load 前注册监听。后续 SDK 调用复用同一条已认证通道。
function receivePort(event: MessageEvent) {
  if (event.source !== globalThis.parent || event.ports.length !== 1 || !object(event.data)) return;
  const { type, nonce, protocolVersion } = event.data;
  if (type !== "agentos:runtime-connect" || typeof nonce !== "string" || !nonce) return;
  const port = event.ports[0];
  if (connection) {
    port.close();
    return;
  }
  if (protocolVersion !== 1) {
    port.close();
    closed(unsupported());
    return;
  }
  failure = undefined;
  connection = new Transport(port, nonce, initialized, closed);
}

if (globalThis.parent && !Object.is(globalThis.parent, globalThis)) {
  globalThis.addEventListener("message", receivePort);
  globalThis.addEventListener("pagehide", () => connection?.close());
}

export function markApplicationPreviewRendered(): void {
  previewRendered = true;
  connection?.markPreviewRendered();
}

export function connectApplicationRuntime(
  options: RequestOptions = {},
): Promise<ApplicationRuntime> {
  if (options.signal?.aborted) return Promise.reject(options.signal.reason);
  if (runtime) return Promise.resolve(runtime);
  if (failure) return Promise.reject(failure);
  return waitFor<ApplicationRuntime>({ timeoutMs: 5000, ...options }, (resolve, reject) => {
    const receive: Waiter = (value, error) => value ? resolve(value) : reject(error);
    waiters.add(receive);
    return () => waiters.delete(receive);
  });
}
