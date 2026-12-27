import { RuntimeError } from "./errors.ts";
import type { CommandHandler, CommandResult, Payload, RuntimeCapabilities } from "./types.ts";

export class UICommands {
  private handlers = new Map<string, CommandHandler>();
  private results = new Map<string, Promise<CommandResult>>();
  private names: Set<string>;

  constructor(capabilities: RuntimeCapabilities) {
    this.names = new Set(capabilities.uiCommands.map((item) => item.name));
  }

  onCommand<T = Payload>(name: string, handler: CommandHandler<T>) {
    if (!this.names.has(name)) {
      throw new RuntimeError("command_not_allowed", "应用未声明此页面命令");
    }
    if (this.handlers.has(name)) {
      throw new RuntimeError("command_already_registered", "该页面命令已经注册");
    }
    const run = handler as CommandHandler;
    this.handlers.set(name, run);
    return () => {
      if (this.handlers.get(name) === run) this.handlers.delete(name);
    };
  }

  execute(id: string, name: string, payload: Payload): Promise<CommandResult> {
    // 端口重投同一命令时复用首次处理结果，避免页面重复跳转。
    const known = this.results.get(id);
    if (known) return known;
    const result = this.handle(name, payload);
    this.results.set(id, result);
    if (this.results.size > 256) {
      const oldest = this.results.keys().next();
      if (!oldest.done) this.results.delete(oldest.value);
    }
    return result;
  }

  private async handle(name: string, payload: Payload): Promise<CommandResult> {
    const run = this.handlers.get(name);
    if (!run) return { handled: false, error: "页面尚未注册此命令" };
    try {
      const result = await run(payload);
      if (typeof result.handled === "boolean") {
        const response: CommandResult = { handled: result.handled };
        if (typeof result.error === "string") response.error = result.error.slice(0, 500);
        return response;
      }
    } catch {
      return { handled: false, error: "执行页面命令失败" };
    }
    return { handled: false, error: "页面命令未返回有效回执" };
  }

  clear() {
    this.handlers.clear();
    this.results.clear();
  }
}
