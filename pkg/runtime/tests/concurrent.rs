use std::sync::Arc;

use types::Request;

/// Tests create() + dispatch() with concurrent and interleaved streaming requests.
/// Uses a single create() call to avoid V8 cross-thread issues.
///
/// This test is in its own file (separate binary) because V8 isolates on different
/// threads within the same process can cause SIGSEGV during teardown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_and_interleaved() {
    // A single JS handler that supports both simple echo and delayed streaming,
    // selected by the request path prefix.
    let script = r#"
        function delay(ms) {
            return new Promise(resolve => setTimeout(resolve, ms));
        }

        export async function serve(request) {
            const url = new URL(request.url);

            if (url.pathname.startsWith("/echo/")) {
                // Simple echo: return the path in the body
                return new Response(`path=${url.pathname}`, { status: 200 });
            }

            // Streaming with delays: path like "/stream/N"
            const id = url.pathname;
            const stream = new ReadableStream({
                async start(controller) {
                    for (let i = 0; i < 5; i++) {
                        await delay(200);
                        const chunk = `req${id}:chunk${i}:`;
                        controller.enqueue(new TextEncoder().encode(chunk));
                    }
                    controller.close();
                }
            });
            return new Response(stream, { status: 200 });
        }
    "#
    .to_string();

    let handle = runtime::create(script, 32).unwrap();

    // --- Part 1: concurrent simple requests ---
    {
        let mut tasks = vec![];
        for i in 0..10 {
            let h = handle.clone();
            tasks.push(tokio::spawn(async move {
                let req = Request {
                    path: format!("/echo/{}", i),
                    ..Default::default()
                };
                let streaming = h.dispatch(req).await.unwrap();

                let mut body = Vec::new();
                let mut body_rx = streaming.body;
                while let Some(chunk) = body_rx.recv().await {
                    body.extend_from_slice(&chunk);
                }

                let body_str = String::from_utf8(body).unwrap();
                assert!(
                    body_str.contains(&format!("/echo/{}", i)),
                    "Expected path /echo/{} in body: {}",
                    i,
                    body_str
                );
            }));
        }

        for task in tasks {
            task.await.unwrap();
        }
    }

    // --- Part 2: interleaved streaming ---
    // Each request streams 5 chunks at ~200ms intervals. We dispatch 5 requests
    // concurrently and verify that all 5 started (sent their first chunk) before
    // any of them finished (sent their last chunk).
    {
        let timeline = Arc::new(tokio::sync::Mutex::new(Vec::<(usize, usize)>::new()));

        let mut tasks = vec![];
        for i in 0..5 {
            let h = handle.clone();
            let timeline = timeline.clone();
            tasks.push(tokio::spawn(async move {
                let req = Request {
                    path: format!("/stream/{}", i),
                    ..Default::default()
                };
                let streaming = h.dispatch(req).await.unwrap();
                assert_eq!(streaming.head.status, 200);

                let mut body_rx = streaming.body;
                let mut full_body = Vec::new();
                while let Some(chunk) = body_rx.recv().await {
                    full_body.extend_from_slice(&chunk);

                    // Each chunk looks like "req/stream/N:chunkM:"
                    // Split by ':' gives ["req/stream/N", "chunkM", ""]
                    let text = String::from_utf8_lossy(&chunk);
                    for part in text.split(':') {
                        if let Some(idx_str) = part.strip_prefix("chunk") {
                            if let Ok(chunk_idx) = idx_str.parse::<usize>() {
                                timeline.lock().await.push((i, chunk_idx));
                            }
                        }
                    }
                }

                let body_str = String::from_utf8(full_body).unwrap();
                // Verify all 5 chunks arrived for this request
                for c in 0..5 {
                    assert!(
                        body_str.contains(&format!("chunk{}:", c)),
                        "Request {} missing chunk {}, body: {}",
                        i,
                        c,
                        body_str
                    );
                }
            }));
        }

        for task in tasks {
            task.await.unwrap();
        }

        let timeline = timeline.lock().await;

        // Find when (timeline index) each request's first and last chunk arrived
        let mut first_chunk = [usize::MAX; 5];
        let mut last_chunk = [0usize; 5];
        for (idx, (req_id, _chunk_idx)) in timeline.iter().enumerate() {
            if idx < first_chunk[*req_id] {
                first_chunk[*req_id] = idx;
            }
            if idx > last_chunk[*req_id] {
                last_chunk[*req_id] = idx;
            }
        }

        // All 5 requests must have started
        for i in 0..5 {
            assert!(first_chunk[i] != usize::MAX, "Request {} never started", i);
        }

        // The latest "first chunk" must arrive before the earliest "last chunk".
        // This proves all requests were in-flight simultaneously.
        let latest_start = *first_chunk.iter().max().unwrap();
        let earliest_finish = *last_chunk.iter().min().unwrap();
        assert!(
            latest_start < earliest_finish,
            "Requests did not interleave! Latest first-chunk at timeline[{}], \
             earliest last-chunk at timeline[{}]. Timeline: {:?}",
            latest_start,
            earliest_finish,
            *timeline
        );
    }

    // Clean shutdown: wait for the JS thread to fully exit
    handle.join();
}
