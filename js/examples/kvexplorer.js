export async function serve(request) {
  const url = new URL(request.url);
  const path = url.pathname;
  const p = url.searchParams;

  if (path === "/api/all") {
    const ns = p.get("ns");
    if (!ns) return json({ error: "missing ns" }, 400);
    const db = kv(ns);
    const keys = db.list("");
    const entries = keys.map((key) => {
      const value = db.get(key);
      return { key, value, type: typeof value };
    });
    return json(entries);
  }

  if (path === "/api/get") {
    const ns = p.get("ns");
    const key = p.get("key");
    if (!ns || !key) return json({ error: "missing ns or key" }, 400);
    const db = kv(ns);
    const value = db.get(key);
    if (value === null) return json({ error: "not found" }, 404);
    return json({ key, value, type: typeof value });
  }

  if (path === "/api/set" && request.method === "POST") {
    const body = await request.json();
    const ns = body.ns;
    const key = body.key;
    const type = body.type || "string";
    let value = body.value;
    if (!ns || !key) return json({ error: "missing ns or key" }, 400);
    if (value === undefined || value === null) value = "";
    if (type === "number") {
      value = Number(value);
      if (Number.isNaN(value)) return json({ error: "invalid number" }, 400);
    }
    const db = kv(ns);
    db.set(key, value);
    return json({ ok: true, key, value, type: typeof value });
  }

  if (path === "/api/delete" && request.method === "POST") {
    const body = await request.json();
    const ns = body.ns;
    const key = body.key;
    if (!ns || !key) return json({ error: "missing ns or key" }, 400);
    const db = kv(ns);
    const deleted = db.delete(key);
    return json({ deleted });
  }

  return new Response(HTML, {
    headers: { "Content-Type": "text/html; charset=utf-8" },
  });
}

function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json" },
  });
}

const HTML = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>KV Explorer</title>
<style>
* { box-sizing: border-box; margin: 0; padding: 0; }
body { font-family: monospace; max-width: 640px; margin: 0 auto; padding: 16px; }
h1 { font-size: 1.2rem; margin-bottom: 12px; }
input, select { font-family: inherit; font-size: inherit; padding: 4px 6px; }
button { font-family: inherit; font-size: inherit; padding: 4px 10px; cursor: pointer; }
.bar { display: flex; gap: 6px; margin-bottom: 12px; }
.bar input { flex: 1; }
.toolbar { display: none; gap: 6px; margin-bottom: 12px; }
.toolbar.visible { display: flex; }
.tree { border: 1px solid #ccc; margin-bottom: 12px; font-size: 13px; }
.tree-empty { padding: 12px; color: #888; }
.tree-row { display: flex; align-items: center; padding: 3px 6px; border-bottom: 1px solid #eee; }
.tree-row:hover { background: #f0f0f0; }
.tree-row.selected { background: #d0e0ff; }
.arrow { width: 16px; text-align: center; cursor: pointer; flex-shrink: 0; }
.name { margin-right: 6px; }
.key-name { cursor: pointer; text-decoration: underline; }
.badge { font-size: 10px; font-weight: bold; margin-right: 6px; }
.badge.str { color: green; }
.badge.num { color: blue; }
.preview { color: #666; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.panel { border: 1px solid #ccc; padding: 12px; margin-bottom: 12px; display: none; }
.panel.visible { display: block; }
.panel h3 { font-size: 13px; margin-bottom: 8px; }
.field { margin-bottom: 6px; }
.field label { display: block; font-size: 11px; color: #666; }
.field input, .field select { width: 100%; }
.panel-actions { display: flex; gap: 6px; margin-top: 8px; }
.status { font-size: 11px; color: #666; margin-top: 6px; }
</style>
</head>
<body>
<h1>KV Explorer</h1>

<div class="bar">
  <input type="text" id="ns-input" placeholder="namespace (e.g. count)">
  <button id="connect-btn">Connect</button>
</div>

<div class="toolbar" id="toolbar">
  <button id="new-btn">+ New Key</button>
  <button id="refresh-btn">Refresh</button>
</div>

<div class="panel" id="new-panel">
  <h3>New Key</h3>
  <div class="field"><label>Key</label><input type="text" id="new-key" placeholder="e.g. user.alice.age"></div>
  <div class="field"><label>Type</label><select id="new-type"><option value="string">string</option><option value="number">number</option></select></div>
  <div class="field"><label>Value</label><input type="text" id="new-value"></div>
  <div class="panel-actions"><button id="create-btn">Create</button><button id="cancel-new-btn">Cancel</button></div>
  <div class="status" id="new-status"></div>
</div>

<div class="tree" id="tree"><div class="tree-empty">Enter a namespace and click Connect</div></div>

<div class="panel" id="editor">
  <h3>Edit Key</h3>
  <div class="field"><label>Key</label><input type="text" id="edit-key" readonly></div>
  <div class="field"><label>Type</label><select id="edit-type"><option value="string">string</option><option value="number">number</option></select></div>
  <div class="field"><label>Value</label><input type="text" id="edit-value"></div>
  <div class="panel-actions">
    <button id="save-btn">Save</button>
    <button id="delete-btn">Delete</button>
  </div>
  <div class="status" id="edit-status"></div>
</div>

<script>
(function() {
  let ns = "";
  let entries = [];
  let selectedKey = null;
  const expanded = new Set();

  const $ = (s) => document.querySelector(s);

  $("#connect-btn").onclick = () => {
    ns = $("#ns-input").value.trim();
    if (!ns) return;
    $("#toolbar").classList.add("visible");
    load();
  };
  $("#ns-input").onkeydown = (e) => { if (e.key === "Enter") $("#connect-btn").click(); };
  $("#refresh-btn").onclick = load;
  $("#new-btn").onclick = () => {
    const p = $("#new-panel");
    p.classList.toggle("visible");
    if (p.classList.contains("visible")) { $("#new-key").value = ""; $("#new-value").value = ""; $("#new-status").textContent = ""; }
  };
  $("#cancel-new-btn").onclick = () => $("#new-panel").classList.remove("visible");
  $("#create-btn").onclick = createKey;
  $("#save-btn").onclick = saveKey;
  $("#delete-btn").onclick = deleteKey;

  async function load() {
    const res = await fetch("/api/all?ns=" + encodeURIComponent(ns));
    entries = await res.json();
    if (entries.error) { $("#tree").innerHTML = '<div class="tree-empty">Error: ' + esc(entries.error) + '</div>'; return; }
    render();
  }

  function buildTree(entries) {
    const root = { children: {} };
    for (const e of entries) {
      const parts = e.key.split(".");
      let node = root;
      for (let i = 0; i < parts.length; i++) {
        const seg = parts[i];
        if (!node.children[seg]) node.children[seg] = { children: {} };
        node = node.children[seg];
        if (i === parts.length - 1) {
          node.isKey = true;
          node.value = e.value;
          node.type = e.type;
          node.fullKey = e.key;
        }
      }
    }
    return root;
  }

  function render() {
    const tree = buildTree(entries);
    const treeEl = $("#tree");
    if (entries.length === 0) {
      treeEl.innerHTML = '<div class="tree-empty">No keys</div>';
      return;
    }
    treeEl.innerHTML = "";
    renderNode(tree, treeEl, "", 0);
  }

  function renderNode(node, parent, prefix, depth) {
    const keys = Object.keys(node.children).sort();
    for (const seg of keys) {
      const child = node.children[seg];
      const fullPath = prefix ? prefix + "." + seg : seg;
      const hasChildren = Object.keys(child.children).length > 0;

      const row = document.createElement("div");
      row.className = "tree-row";
      if (child.isKey && child.fullKey === selectedKey) row.classList.add("selected");
      row.style.paddingLeft = (6 + depth * 16) + "px";

      const arrow = document.createElement("span");
      arrow.className = "arrow";
      if (hasChildren) {
        arrow.textContent = expanded.has(fullPath) ? "\\u25BC" : "\\u25B6";
        arrow.onclick = () => { if (expanded.has(fullPath)) expanded.delete(fullPath); else expanded.add(fullPath); render(); };
      }
      row.appendChild(arrow);

      const name = document.createElement("span");
      name.className = "name";
      name.textContent = seg;
      if (child.isKey) {
        name.classList.add("key-name");
        name.onclick = () => selectKey(child.fullKey, child.value, child.type);
      }
      row.appendChild(name);

      if (child.isKey) {
        const badge = document.createElement("span");
        badge.className = "badge " + (child.type === "number" ? "num" : "str");
        badge.textContent = child.type === "number" ? "num" : "str";
        row.appendChild(badge);

        const preview = document.createElement("span");
        preview.className = "preview";
        preview.textContent = String(child.value).substring(0, 60);
        row.appendChild(preview);
      }

      parent.appendChild(row);

      if (hasChildren && expanded.has(fullPath)) {
        renderNode(child, parent, fullPath, depth + 1);
      }
    }
  }

  function selectKey(key, value, type) {
    selectedKey = key;
    $("#editor").classList.add("visible");
    $("#edit-key").value = key;
    $("#edit-type").value = type;
    $("#edit-value").value = String(value);
    $("#edit-status").textContent = "";
    render();
  }

  async function createKey() {
    const key = $("#new-key").value.trim();
    const type = $("#new-type").value;
    const value = $("#new-value").value;
    if (!key) { $("#new-status").textContent = "Key is required"; return; }
    const res = await fetch("/api/set", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ns, key, value, type }),
    });
    const data = await res.json();
    if (data.error) { $("#new-status").textContent = "Error: " + data.error; return; }
    $("#new-panel").classList.remove("visible");
    await load();
  }

  async function saveKey() {
    const key = $("#edit-key").value;
    const type = $("#edit-type").value;
    const value = $("#edit-value").value;
    const res = await fetch("/api/set", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ns, key, value, type }),
    });
    const data = await res.json();
    if (data.error) { $("#edit-status").textContent = "Error: " + data.error; return; }
    $("#edit-status").textContent = "Saved";
    await load();
  }

  async function deleteKey() {
    const key = $("#edit-key").value;
    if (!confirm("Delete " + key + "?")) return;
    const res = await fetch("/api/delete", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ ns, key }),
    });
    const data = await res.json();
    if (data.error) { $("#edit-status").textContent = "Error: " + data.error; return; }
    selectedKey = null;
    $("#editor").classList.remove("visible");
    await load();
  }

  function esc(s) { const d = document.createElement("div"); d.textContent = s; return d.innerHTML; }
})();
</script>
</body>
</html>`;
