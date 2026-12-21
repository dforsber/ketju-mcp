// Synthetic owner responses must echo the actual request, including in browser fixtures.
export function receiptData(request_id: string | null, rows = 1) {
  if (!request_id) throw Error("Missing ingest request ID");
  return {
    status: "success",
    rows,
    request_id,
    owner_instance: "00000000-0000-4000-8000-000000000300",
    remaining_ms: 1800,
  };
}

export function receipt(init?: RequestInit, rows = 1) {
  return Response.json(
    receiptData(
      new Headers(init?.headers).get("x-boilstream-request-id"),
      rows,
    ),
  );
}
