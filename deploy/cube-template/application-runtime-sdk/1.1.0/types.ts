export type RuntimeStatus = "connecting" | "ready" | "degraded" | "disconnected";
export type Json = string | number | boolean | null | Json[] | { [name: string]: Json };
export type Payload = Record<string, Json>;

export interface RuntimeIdentity {
  applicationId: string;
  applicationVersionId: string;
  editSequence: number;
  buildId: string;
  sessionId: string;
  pageInstanceId: string;
  mode: "development" | "production";
  sdkVersion: string;
  protocolVersion: number;
  ontologies: OntologyBinding[];
}

export interface OntologyBinding {
  ontologyId: string;
  ontologyReleaseId: string;
  versionNumber: string;
  compatibility: "compatible" | "incompatible" | "unavailable";
}

export interface RuntimeCapabilities {
  schemaVersion: 2;
  ontologies: {
    ontologyId: string;
    objects: {
      objectTypeId: string;
      fields: string[];
      filterFields: string[];
      sortFields: string[];
      maxPageSize: number;
    }[];
    links: { linkTypeId: string; directions: Direction[] }[];
    actions: { actionId: string }[];
  }[];
  uiCommands: { name: string; description: string; inputSchema: Payload }[];
  issues: { ontologyId: string; message: string; elementId?: string; field?: string }[];
}

export type Direction = "outgoing" | "incoming";
export type Filters = Record<string, (string | number | boolean | null)[]>;
export interface Query {
  fields?: string[];
  filters?: Filters;
  sort?: { field: string; direction: "asc" | "desc" }[];
  page?: number;
  pageSize?: number;
}

export interface RelatedQuery extends Query {
  instanceId: string;
  direction: Direction;
}

export type Metric =
  | { operation: "count"; field?: string }
  | { operation: "sum" | "avg" | "min" | "max"; field: string };

export interface AggregateQuery {
  filters?: Filters;
  metrics: Metric[];
}

export interface AggregateResult {
  metrics: (Metric & { value: number | null })[];
}

export interface ObjectInstance<T = Payload> {
  id: string;
  fields: T;
}

export interface Page<T = Payload> {
  items: ObjectInstance<T>[];
  total: number;
  page: number;
  pageSize: number;
}

export interface ActionInput {
  targetInstanceId?: string;
  parameters?: Payload;
  clientRequestId: string;
}

export interface ActionResult {
  logId: string;
  status: "pending" | "executing" | "success" | "failed" | "rejected";
  message?: string;
}

export interface PageContext {
  route: string;
  selected?: { ontologyId: string; objectTypeId: string; instanceId: string }[];
  filters?: Payload;
}

export interface CommandResult {
  handled: boolean;
  error?: string;
}

export type CommandHandler<T = Payload> = (payload: T) => CommandResult | Promise<CommandResult>;
export interface RequestOptions {
  signal?: AbortSignal;
  timeoutMs?: number;
}
export type Method =
  | "objects.list"
  | "objects.detail"
  | "objects.aggregate"
  | "links.related"
  | "actions.run"
  | "actions.getStatus"
  | "context.update";
export type Call = <T>(method: Method, payload: object, options?: RequestOptions) => Promise<T>;
