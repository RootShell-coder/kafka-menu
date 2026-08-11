export interface ListPageParams {
  pageSize: number;
  pageToken: string;
  filter: string;
  sort: string;
  order: "asc" | "desc";
  fields?: string[];
  timeoutMs?: number;
}

export function listQuery(params: ListPageParams): string {
  const query = new URLSearchParams({
    page_size: String(params.pageSize),
    filter: params.filter,
    sort: params.sort,
    order: params.order,
    timeout_ms: String(params.timeoutMs ?? 30_000),
  });
  if (params.pageToken) query.set("page_token", params.pageToken);
  if (params.fields?.length) query.set("fields", params.fields.join(","));
  return query.toString();
}
