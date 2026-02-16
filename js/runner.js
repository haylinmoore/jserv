import { serve } from "ttoef:/user.js";

const { op_recv_request, op_get_request, op_start_response,
        op_send_body_chunk, op_finish_body } = Deno.core.ops;

async function handleRequest(reqRid) {
  try {
    const raw = op_get_request(reqRid);
    const request = new Request(`http://${raw.host}${raw.path}`, {
      method: raw.method,
      headers: raw.headers,
    });

    const response = await serve(request);

    const headers = {};
    response.headers.forEach((v, k) => { headers[k] = v; });
    const bodyRid = op_start_response(reqRid, { status: response.status, headers });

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

// Main loop - runs forever until channel closes
try {
  while (true) {
    const reqRid = await op_recv_request();
    handleRequest(reqRid); // fire-and-forget: no await
  }
} catch (e) {
  // Channel closed = normal shutdown
}
