const {
  op_recv_request,
  op_get_request,
  op_match_route,
  op_start_response,
  op_send_body_chunk,
  op_finish_body,
  op_read_request_body,
} = Deno.core.ops;

const handlerCache = new Map();

async function getHandler(host, path) {
  const module = op_match_route(host, path);
  if (module === null || module === undefined) return null;
  if (handlerCache.has(module)) return handlerCache.get(module);
  const m = await import(module);
  if (m.serve) {
    handlerCache.set(module, m.serve);
    return m.serve;
  }
  return null;
}

async function handleRequest(reqRid) {
  try {
    const raw = op_get_request(reqRid);
    const handler = await getHandler(raw.host, raw.path);
    if (!handler) {
      const bodyRid = op_start_response(reqRid, { status: 404, headers: {} });
      await op_send_body_chunk(bodyRid, new TextEncoder().encode("Not Found"));
      op_finish_body(bodyRid);
      return;
    }
    let body = null;
    if (raw.method !== "GET" && raw.method !== "HEAD") {
      body = new ReadableStream({
        async pull(controller) {
          const chunk = await op_read_request_body(raw.bodyRid);
          if (chunk) {
            controller.enqueue(new Uint8Array(chunk));
          } else {
            controller.close();
          }
        },
      });
    }
    const request = new Request("http://" + raw.host + raw.path, {
      method: raw.method,
      headers: raw.headers,
      body,
    });
    const response = await handler(request);
    const headers = {};
    response.headers.forEach((v, k) => {
      headers[k] = v;
    });
    const bodyRid = op_start_response(reqRid, {
      status: response.status,
      headers,
    });
    if (response.body) {
      const reader = response.body.getReader();
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          await op_send_body_chunk(bodyRid, value);
        }
      } finally {
        reader.releaseLock();
      }
    }
    op_finish_body(bodyRid);
  } catch (e) {
    console.error("Error handling request:", e);
  }
}

try {
  while (true) {
    const reqRid = await op_recv_request();
    handleRequest(reqRid);
  }
} catch (e) {}
