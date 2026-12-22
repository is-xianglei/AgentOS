export class RuntimeError extends Error {
  constructor(
    readonly code: string,
    message: string,
    readonly retryable = false,
  ) {
    super(message);
    this.name = "RuntimeError";
  }
}

export function disconnected() {
  return new RuntimeError("runtime_disconnected", "应用运行连接已断开", true);
}
