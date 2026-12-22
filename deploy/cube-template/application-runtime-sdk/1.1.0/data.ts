import type {
  AggregateQuery,
  AggregateResult,
  Call,
  ObjectInstance,
  Page,
  Payload,
  Query,
  RelatedQuery,
  RequestOptions,
} from "./types.ts";

export function dataClient(ontologyId: string, call: Call) {
  return {
    objects: {
      list<T = Payload>(objectTypeId: string, query: Query = {}, options?: RequestOptions) {
        return call<Page<T>>("objects.list", { ontologyId, objectTypeId, query }, options);
      },
      detail<T = Payload>(objectTypeId: string, instanceId: string, options?: RequestOptions) {
        return call<ObjectInstance<T>>(
          "objects.detail",
          { ontologyId, objectTypeId, instanceId },
          options,
        );
      },
      aggregate(objectTypeId: string, query: AggregateQuery, options?: RequestOptions) {
        return call<AggregateResult>(
          "objects.aggregate",
          { ontologyId, objectTypeId, query },
          options,
        );
      },
    },
    links: {
      related<T = Payload>(linkTypeId: string, query: RelatedQuery, options?: RequestOptions) {
        return call<Page<T>>("links.related", { ontologyId, linkTypeId, query }, options);
      },
    },
  };
}
