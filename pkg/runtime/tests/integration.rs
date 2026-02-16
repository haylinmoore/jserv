use tokio::sync::{mpsc, oneshot};
use tokio::task::LocalSet;
use types::{Bytes, Request};

async fn run_script(req: Request, script: &str) -> types::Response {
    let (tx, rx) = oneshot::channel();
    let script = script.to_string();

    let local = LocalSet::new();
    local.spawn_local(async move {
        runtime::run(req, script, tx).await.unwrap();
    });

    // Everything must run inside the LocalSet so the JS event loop keeps
    // getting polled while we receive body chunks.
    local
        .run_until(async {
            let streaming = rx.await.expect("Failed to receive streaming response");

            let mut body = Vec::new();
            let mut body_rx = streaming.body;
            while let Some(chunk) = body_rx.recv().await {
                body.extend_from_slice(&chunk);
            }

            types::Response {
                status: streaming.head.status,
                headers: streaming.head.headers,
                body: types::Bytes::from(body),
            }
        })
        .await
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_integration() {
    // basic_response
    {
        let req = Request {
            method: "GET".into(),
            path: "/".into(),
            host: "localhost".into(),
            ..Default::default()
        };

        let resp = run_script(
            req,
            r#"
            export function serve(request) {
                return new Response("hello", { status: 200 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"hello");
    }

    // custom_headers
    {
        let resp = run_script(
            Request::default(),
            r#"
            export function serve(request) {
                return new Response("ok", {
                    status: 200,
                    headers: { "X-Custom": "test-value", "X-Another": "foo" },
                });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);

        let custom = resp
            .headers
            .iter()
            .find(|(k, _)| k.to_lowercase() == "x-custom");
        assert!(custom.is_some(), "x-custom header missing");
        assert_eq!(custom.unwrap().1, "test-value");

        let another = resp
            .headers
            .iter()
            .find(|(k, _)| k.to_lowercase() == "x-another");
        assert!(another.is_some(), "x-another header missing");
        assert_eq!(another.unwrap().1, "foo");
    }

    // status_codes
    {
        let resp = run_script(
            Request::default(),
            r#"
            export function serve(request) {
                return new Response("not found", { status: 404 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 404);
        assert_eq!(resp.body.as_ref(), b"not found");
    }

    // request_fields
    {
        let req = Request {
            method: "POST".into(),
            path: "/hello/world".into(),
            host: "example.com".into(),
            ..Default::default()
        };

        let resp = run_script(
            req,
            r#"
            export function serve(request) {
                const url = new URL(request.url);
                const body = `method=${request.method} path=${url.pathname}`;
                return new Response(body, { status: 200 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);
        let body = String::from_utf8(resp.body.to_vec()).unwrap();
        assert!(body.contains("method=POST"), "body was: {}", body);
        assert!(body.contains("path=/hello/world"), "body was: {}", body);
    }

    // async_handler
    {
        let resp = run_script(
            Request::default(),
            r#"
            export async function serve(request) {
                const value = await Promise.resolve("async works");
                return new Response(value, { status: 200 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"async works");
    }

    // streaming_body — proves that the body streams in multiple chunks
    // rather than being buffered into a single blob. The head (status + headers)
    // arrives via the oneshot before any body data is consumed.
    {
        let (tx, rx) = oneshot::channel();
        let script = r#"
            export function serve(request) {
                const stream = new ReadableStream({
                    start(controller) {
                        controller.enqueue(new TextEncoder().encode("chunk1"));
                        controller.enqueue(new TextEncoder().encode("chunk2"));
                        controller.enqueue(new TextEncoder().encode("chunk3"));
                        controller.close();
                    }
                });
                return new Response(stream, {
                    status: 200,
                    headers: { "X-Stream": "yes" },
                });
            }
        "#
        .to_string();

        let req = Request::default();
        let local = LocalSet::new();

        local.spawn_local(async move {
            runtime::run(req, script, tx).await.unwrap();
        });

        let (head, chunks) = local
            .run_until(async {
                let streaming = rx.await.expect("Failed to receive streaming response");

                let head = streaming.head;
                let mut body_rx = streaming.body;

                let mut chunks: Vec<Vec<u8>> = Vec::new();
                while let Some(chunk) = body_rx.recv().await {
                    chunks.push(chunk.to_vec());
                }

                (head, chunks)
            })
            .await;

        assert_eq!(head.status, 200);
        let stream_header = head
            .headers
            .iter()
            .find(|(k, _)| k.to_lowercase() == "x-stream");
        assert!(stream_header.is_some(), "x-stream header missing");
        assert_eq!(stream_header.unwrap().1, "yes");

        // Multiple chunks proves streaming, not buffered
        assert!(
            chunks.len() > 1,
            "Expected multiple body chunks for streaming, got {} chunk(s)",
            chunks.len()
        );

        let full_body: Vec<u8> = chunks.into_iter().flatten().collect();
        assert_eq!(full_body, b"chunk1chunk2chunk3");
    }

    // post_text_body — proves POST request body is readable via request.text()
    {
        let (body_tx, body_rx) = mpsc::channel::<Bytes>(1);
        body_tx.send(Bytes::from("hello from POST")).await.unwrap();
        drop(body_tx);

        let req = Request {
            method: "POST".into(),
            path: "/".into(),
            host: "localhost".into(),
            body: body_rx,
            ..Default::default()
        };

        let resp = run_script(
            req,
            r#"
            export async function serve(request) {
                const body = await request.text();
                return new Response("body=" + body, { status: 200 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"body=hello from POST");
    }

    // put_json_body — proves PUT with JSON body is readable via request.json()
    {
        let (body_tx, body_rx) = mpsc::channel::<Bytes>(1);
        body_tx
            .send(Bytes::from(r#"{"key":"test","value":42}"#))
            .await
            .unwrap();
        drop(body_tx);

        let req = Request {
            method: "PUT".into(),
            path: "/".into(),
            host: "localhost".into(),
            headers: vec![("content-type".into(), "application/json".into())],
            body: body_rx,
        };

        let resp = run_script(
            req,
            r#"
            export async function serve(request) {
                const data = await request.json();
                return new Response("key=" + data.key + " value=" + data.value, { status: 200 });
            }
        "#,
        )
        .await;

        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"key=test value=42");
    }

    // post_multipart_body — proves larger body streamed across multiple chunks
    {
        let (body_tx, body_rx) = mpsc::channel::<Bytes>(1);

        let req = Request {
            method: "POST".into(),
            path: "/".into(),
            host: "localhost".into(),
            body: body_rx,
            ..Default::default()
        };

        // Spawn a task to send body chunks concurrently with the runtime
        let send_handle = tokio::spawn(async move {
            body_tx.send(Bytes::from("chunk1-")).await.unwrap();
            body_tx.send(Bytes::from("chunk2-")).await.unwrap();
            body_tx.send(Bytes::from("chunk3")).await.unwrap();
            drop(body_tx);
        });

        let resp = run_script(
            req,
            r#"
            export async function serve(request) {
                const body = await request.text();
                return new Response("got:" + body, { status: 200 });
            }
        "#,
        )
        .await;

        send_handle.await.unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"got:chunk1-chunk2-chunk3");
    }
}
