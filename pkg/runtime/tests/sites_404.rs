use std::collections::HashMap;
use std::io::Write;

use types::Request;

fn write_script(dir: &std::path::Path, name: &str, content: &str) -> String {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(content.as_bytes()).unwrap();
    path.to_string_lossy().into()
}

/// Test that unmatched requests return 404 when no catch-all route exists.
/// Separate binary to avoid V8 cross-thread SIGSEGV.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_match_returns_404() {
    let dir = tempfile::tempdir().unwrap();

    let script_path = write_script(
        dir.path(),
        "specific.js",
        "export function serve(request) { return new Response('specific', { status: 200 }); }",
    );

    let routes = vec![runtime::RouteConfig {
        host: Some("specific.com".into()),
        path: None,
        script_path,
    }];

    let (handle, _reload_tx) = runtime::create_with_config(routes, HashMap::new(), 32).unwrap();

    // Matched host works
    let streaming = handle
        .dispatch(Request {
            host: "specific.com".into(),
            path: "/".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let status = streaming.head.status;
    let mut body = Vec::new();
    let mut body_rx = streaming.body;
    while let Some(chunk) = body_rx.recv().await {
        body.extend_from_slice(&chunk);
    }
    assert_eq!(status, 200);
    assert_eq!(String::from_utf8(body).unwrap(), "specific");

    // Unmatched host -> 404
    let streaming = handle
        .dispatch(Request {
            host: "unknown.com".into(),
            path: "/".into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let status = streaming.head.status;
    let mut body = Vec::new();
    let mut body_rx = streaming.body;
    while let Some(chunk) = body_rx.recv().await {
        body.extend_from_slice(&chunk);
    }
    assert_eq!(status, 404);
    assert_eq!(String::from_utf8(body).unwrap(), "Not Found");

    handle.join();
}
