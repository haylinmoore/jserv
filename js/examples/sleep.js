export async function serve(request) {
  await new Promise((resolve) => setTimeout(resolve, 1000));
  return new Response("awake\n");
}
