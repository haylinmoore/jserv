export function serve(request) {
  const url = new URL(request.url);
  return new Response("Hello from " + url.pathname);
}
