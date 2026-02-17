use std::sync::Arc;

use types::Request;

/// Test that unmatched requests return 404 when no catch-all route exists.
/// Separate binary to avoid V8 cross-thread SIGSEGV.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_match_returns_404() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");

    let system_db =
        Arc::new(ops::system_db::SystemDb::open(&data_dir.join("_system.redb")).unwrap());

    system_db
        .set_script(
            "specific",
            "export function serve(request) { return new Response('specific', { status: 200 }); }",
        )
        .unwrap();

    system_db
        .set_routes(&[ops::system_db::RouteEntry {
            host: Some("specific.com".into()),
            path: None,
            script: "specific".into(),
        }])
        .unwrap();

    let kv_manager = ops::kv::KvManager::new(data_dir).unwrap();
    let pool = runtime::create_pool(kv_manager, system_db, 32, 1).unwrap();

    // Matched host works
    let streaming = pool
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
    let streaming = pool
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

    pool.join();
}
