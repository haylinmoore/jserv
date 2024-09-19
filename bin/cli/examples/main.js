export async function main() {
    console.log('Hello, world!');

    const req = await fetch('https://example.com');
    const text = await req.text();
    console.log("text on example.com", text);
}