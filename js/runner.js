import { serve } from "ttoef:/user.js";

const { op_get_request, op_start_response, op_send_body_chunk, op_finish_body } = Deno.core.ops;

const raw = op_get_request();

const url = `http://${raw.host}${raw.path}`;
const request = new Request(url, {
  method: raw.method,
  headers: raw.headers,
});

const response = await serve(request);

const headers = {};
response.headers.forEach((value, key) => {
  headers[key] = value;
});

const bodyRid = op_start_response({ status: response.status, headers });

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
