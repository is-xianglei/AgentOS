import type { Call, PageContext, RequestOptions } from "./types.ts";

export function pageContext(call: Call) {
  return {
    async update(context: PageContext, options?: RequestOptions) {
      await call("context.update", context, options);
    },
  };
}
