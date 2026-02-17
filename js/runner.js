const {
  op_recv_request,
  op_get_request,
  op_match_route,
  op_start_response,
  op_send_body_chunk,
  op_finish_body,
  op_read_request_body,
  op_report_script_error,
} = Deno.core.ops;

const moduleCache = new Map();

function scriptNameFromUrl(url) {
  // Parse jserv:/script/{name}/{hash} -> name
  const prefix = "jserv:/script/";
  if (!url || !url.startsWith(prefix)) return null;
  const rest = url.slice(prefix.length);
  const slash = rest.indexOf("/");
  return slash >= 0 ? rest.slice(0, slash) : rest;
}

async function getModule(moduleUrl) {
  if (moduleUrl === null || moduleUrl === undefined) return null;
  if (moduleCache.has(moduleUrl)) return moduleCache.get(moduleUrl);
  const m = await import(moduleUrl);
  moduleCache.set(moduleUrl, m);
  return m;
}

async function handleRequest(reqRid) {
  let scriptName = null;
  try {
    const raw = op_get_request(reqRid);

    // Resolve module URL early so script name is available in catch blocks
    const moduleUrl = op_match_route(raw.host, raw.path);
    scriptName = scriptNameFromUrl(moduleUrl);

    // WebSocket upgrade path
    if (
      raw.headers["upgrade"] &&
      raw.headers["upgrade"].toLowerCase() === "websocket"
    ) {
      const mod = await getModule(moduleUrl);
      if (!mod || !mod.serveWebSocket) {
        // No WS handler - activate outgoing channel and close
        const outRid = op_start_response(reqRid, { status: 101, headers: {} });
        op_finish_body(outRid);
        return;
      }

      const request = new Request("http://" + raw.host + raw.path, {
        method: raw.method,
        headers: raw.headers,
      });

      // Activate outgoing channel (101 already sent by Hyper)
      const outRid = op_start_response(reqRid, { status: 101, headers: {} });

      const stream = {
        async recv() {
          const data = await op_read_request_body(raw.bodyRid);
          return data ? new TextDecoder().decode(new Uint8Array(data)) : null;
        },
        async send(msg) {
          await op_send_body_chunk(
            outRid,
            new TextEncoder().encode(String(msg)),
          );
        },
        close() {
          op_finish_body(outRid);
        },
      };

      let closed = false;
      const guardedStream = {
        recv: stream.recv,
        send: stream.send,
        close() {
          if (!closed) {
            closed = true;
            op_finish_body(outRid);
          }
        },
      };

      try {
        await mod.serveWebSocket(request, guardedStream);
      } catch (e) {
        const msg = e?.message || String(e);
        console.error("WS handler error:", msg);
        if (scriptName) op_report_script_error(scriptName, msg);
      } finally {
        guardedStream.close();
      }
      return;
    }

    // Normal HTTP path
    const mod = await getModule(moduleUrl);
    const handler = mod && mod.serve ? mod.serve : null;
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
    const msg = e?.message || String(e);
    // Client disconnects are expected, don't log them
    if (!msg.includes("Body stream receiver dropped")) {
      console.error("Error handling request:", msg);
      if (scriptName) op_report_script_error(scriptName, msg);
    }
  }
}

try {
  while (true) {
    const reqRid = await op_recv_request();
    handleRequest(reqRid);
  }
} catch (e) {}
