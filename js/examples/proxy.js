export async function serve(request) {
  const url = new URL(request.url);
  const target = url.searchParams.get("url");

  if (!target) {
    return new Response("Missing ?url= parameter", { status: 400 });
  }

  const upstream = await fetch(target);
  const body = await upstream.arrayBuffer();

  return new Response(body, {
    status: upstream.status,
    headers: upstream.headers,
  });
}
