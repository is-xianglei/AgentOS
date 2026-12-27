import type { ActionInput, ActionResult, Call, RequestOptions } from "./types.ts";

export function actionClient(ontologyId: string, call: Call) {
  return {
    run(actionId: string, query: ActionInput, options?: RequestOptions) {
      return call<ActionResult>("actions.run", { ontologyId, actionId, query }, options);
    },
    getStatus(actionId: string, logId: string, options?: RequestOptions) {
      return call<ActionResult>("actions.getStatus", { ontologyId, actionId, logId }, options);
    },
  };
}
