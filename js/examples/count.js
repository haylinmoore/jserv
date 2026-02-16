let count = 0;

export function serve(request) {
  count++;
  return new Response(`Request #${count}\n`);
}
