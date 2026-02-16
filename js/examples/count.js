const db = kv("count");

export function serve(request) {
  let count = db.get("count.total") || 0;
  count++;
  db.set("count.total", count);
  return new Response(`Request #${count}\n`);
}
