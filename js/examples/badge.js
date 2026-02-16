const W = 88;
const H = 31;
const TOTAL = W * H;
const db = kv("badge");
const KEY = "badge.pixels";

function getPixels() {
  return db.get(KEY) || "0".repeat(TOTAL);
}

export async function serveWebSocket(request, stream) {
  for await (const change of db.watch("badge")) {
    try {
      await stream.send(JSON.stringify(change));
    } catch {
      break;
    }
  }
}

export async function serve(request) {
  const url = new URL(request.url);
  const path = url.pathname;

  if (path === "/badge.png") {
    const pixels = getPixels();
    const png = Deno.core.ops.op_generate_png(pixels, W, H);
    return new Response(png, {
      headers: { "Content-Type": "image/png", "Cache-Control": "no-cache" },
    });
  }

  if (path === "/toggle" && request.method === "POST") {
    const body = await request.json();
    const x = body.x | 0;
    const y = body.y | 0;
    if (x < 0 || x >= W || y < 0 || y >= H) {
      return new Response(JSON.stringify({ error: "out of bounds" }), {
        status: 400,
        headers: { "Content-Type": "application/json" },
      });
    }
    const pixels = getPixels();
    const idx = y * W + x;
    const cur = pixels[idx] === "1";
    const updated =
      pixels.substring(0, idx) + (cur ? "0" : "1") + pixels.substring(idx + 1);
    db.set(KEY, updated);
    return new Response(JSON.stringify({ on: !cur }), {
      headers: { "Content-Type": "application/json" },
    });
  }

  if (path === "/pixels") {
    return new Response(getPixels(), {
      headers: { "Content-Type": "text/plain" },
    });
  }

  const pixels = getPixels();
  return new Response(html(pixels), {
    headers: { "Content-Type": "text/html; charset=utf-8" },
  });
}

function html(pixels) {
  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>88x31 Badge Editor</title>
<style>
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: monospace; padding: 16px; background: #f5f5f5; }
h1 { font-size: 1.2rem; margin-bottom: 8px; }
.info { font-size: 12px; color: #666; margin-bottom: 12px; }
.grid-wrap { display: inline-block; border: 1px solid #999; background: #fff; cursor: crosshair; line-height: 0; }
table { border-collapse: collapse; }
td { width: 8px; height: 8px; padding: 0; }
td.on { background: #000; }
td.off { background: #fff; }
.preview { margin-top: 16px; }
.preview img { image-rendering: pixelated; border: 1px solid #999; }
</style>
</head>
<body>
<h1>88x31 Badge Editor</h1>
<p class="info">${W}x${H} pixels. Click or drag to toggle. <a href="/badge.png">View PNG</a></p>
<div class="grid-wrap">
<table id="grid"></table>
</div>
<div class="preview">
<h3>Preview (4x):</h3>
<img id="preview" src="/badge.png" width="${W * 4}" height="${H * 4}">
</div>
<script>
(function() {
  const W = ${W}, H = ${H};
  let pixels = "${pixels}".split("");
  const table = document.getElementById("grid");
  const cells = [];
  let painting = false;
  let paintValue = null;

  for (let y = 0; y < H; y++) {
    const tr = document.createElement("tr");
    const row = [];
    for (let x = 0; x < W; x++) {
      const td = document.createElement("td");
      td.className = pixels[y * W + x] === "1" ? "on" : "off";
      td.dataset.x = x;
      td.dataset.y = y;
      tr.appendChild(td);
      row.push(td);
    }
    table.appendChild(tr);
    cells.push(row);
  }

  function toggle(td) {
    const x = +td.dataset.x;
    const y = +td.dataset.y;
    const idx = y * W + x;
    if (paintValue === null) {
      paintValue = pixels[idx] === "0" ? "1" : "0";
    }
    if (pixels[idx] === paintValue) return;
    pixels[idx] = paintValue;
    td.className = paintValue === "1" ? "on" : "off";
    fetch("/toggle", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ x, y }),
    });
  }

  table.addEventListener("mousedown", (e) => {
    if (e.target.tagName === "TD") {
      e.preventDefault();
      painting = true;
      paintValue = null;
      toggle(e.target);
    }
  });

  table.addEventListener("mouseover", (e) => {
    if (painting && e.target.tagName === "TD") {
      toggle(e.target);
    }
  });

  let previewTimer = null;
  function refreshPreview() {
    clearTimeout(previewTimer);
    previewTimer = setTimeout(() => {
      document.getElementById("preview").src = "/badge.png?" + Date.now();
    }, 500);
  }

  document.addEventListener("mouseup", () => {
    if (painting) {
      painting = false;
      paintValue = null;
      refreshPreview();
    }
  });

  // Live updates via WebSocket
  function connectWS() {
    const ws = new WebSocket("ws://" + location.host + "/");
    ws.onmessage = (e) => {
      try {
        const { key, value } = JSON.parse(e.data);
        if (key === "${KEY}" && typeof value === "string") {
          pixels = value.split("");
          for (let y = 0; y < H; y++) {
            for (let x = 0; x < W; x++) {
              cells[y][x].className = pixels[y * W + x] === "1" ? "on" : "off";
            }
          }
          refreshPreview();
        }
      } catch {}
    };
    ws.onclose = () => setTimeout(connectWS, 2000);
  }
  connectWS();
})();
</script>
</body>
</html>`;
}
