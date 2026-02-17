use std::sync::Arc;

use types::Request;

async fn dispatch_and_body(pool: &runtime::RuntimePool, req: Request) -> (u32, String) {
    let streaming = pool.dispatch(req).await.unwrap();
    let status = streaming.head.status;
    let mut body = Vec::new();
    let mut body_rx = streaming.body;
    while let Some(chunk) = body_rx.recv().await {
        body.extend_from_slice(&chunk);
    }
    (status, String::from_utf8(body).unwrap())
}

/// KV namespace tests. Single test function to avoid V8 cross-thread SIGSEGV.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_operations() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");

    let system_db =
        Arc::new(ops::system_db::SystemDb::open(&data_dir.join("_system.redb")).unwrap());

    system_db
        .set_script(
            "app",
            r#"
export function serve(request) {
    const url = new URL(request.url);
    const db = kv("test");
    const action = url.pathname;

    if (action === "/setup") {
        db.set("user.alice", "Alice");
        db.set("user.bob", "Bob");
        db.set("user.alice.age", 30);
        db.set("counter", 42);
        return new Response("ok", { status: 200 });
    }

    if (action === "/get-string") {
        const val = db.get("user.alice");
        return new Response(JSON.stringify(val), { status: 200 });
    }

    if (action === "/get-number") {
        const val = db.get("user.alice.age");
        return new Response(JSON.stringify(val), { status: 200 });
    }

    if (action === "/get-missing") {
        const val = db.get("nonexistent");
        return new Response(JSON.stringify(val), { status: 200 });
    }

    if (action === "/list-prefix") {
        const keys = db.list("user");
        return new Response(JSON.stringify(keys), { status: 200 });
    }

    if (action === "/list-nested-prefix") {
        const keys = db.list("user.alice");
        return new Response(JSON.stringify(keys), { status: 200 });
    }

    if (action === "/list-all") {
        const keys = db.list("");
        return new Response(JSON.stringify(keys), { status: 200 });
    }

    if (action === "/delete-exists") {
        const result = db.delete("user.bob");
        return new Response(JSON.stringify(result), { status: 200 });
    }

    if (action === "/delete-missing") {
        const result = db.delete("nonexistent");
        return new Response(JSON.stringify(result), { status: 200 });
    }

    if (action === "/list-after-delete") {
        const keys = db.list("user");
        return new Response(JSON.stringify(keys), { status: 200 });
    }

    if (action === "/overwrite") {
        db.set("user.alice", "Alice Updated");
        const val = db.get("user.alice");
        return new Response(JSON.stringify(val), { status: 200 });
    }

    return new Response("unknown action", { status: 404 });
}
"#,
        )
        .unwrap();

    system_db
        .set_routes(&[ops::system_db::RouteEntry {
            host: None,
            path: None,
            script: "app".into(),
        }])
        .unwrap();

    let kv_manager = ops::kv::KvManager::new(data_dir).unwrap();
    let pool = runtime::create_pool(kv_manager, system_db, 32, 1).unwrap();

    let req = |path: &str| Request {
        host: "localhost".into(),
        path: path.into(),
        ..Default::default()
    };

    // 1. Setup: populate the KV store
    {
        let (status, body) = dispatch_and_body(&pool, req("/setup")).await;
        assert_eq!(status, 200);
        assert_eq!(body, "ok");
    }

    // 2. Get string value
    {
        let (status, body) = dispatch_and_body(&pool, req("/get-string")).await;
        assert_eq!(status, 200);
        assert_eq!(body, r#""Alice""#);
    }

    // 3. Get number value
    {
        let (status, body) = dispatch_and_body(&pool, req("/get-number")).await;
        assert_eq!(status, 200);
        assert_eq!(body, "30");
    }

    // 4. Get missing key returns null
    {
        let (status, body) = dispatch_and_body(&pool, req("/get-missing")).await;
        assert_eq!(status, 200);
        assert_eq!(body, "null");
    }

    // 5. List with prefix "user" — returns keys starting with "user."
    {
        let (status, body) = dispatch_and_body(&pool, req("/list-prefix")).await;
        assert_eq!(status, 200);
        let keys: Vec<String> = serde_json::from_str(&body).unwrap();
        assert_eq!(keys.len(), 3);
        assert!(keys.contains(&"user.alice".to_string()));
        assert!(keys.contains(&"user.bob".to_string()));
        assert!(keys.contains(&"user.alice.age".to_string()));
    }

    // 6. List with nested prefix "user.alice" — returns keys starting with "user.alice."
    {
        let (status, body) = dispatch_and_body(&pool, req("/list-nested-prefix")).await;
        assert_eq!(status, 200);
        let keys: Vec<String> = serde_json::from_str(&body).unwrap();
        assert_eq!(keys, vec!["user.alice.age"]);
    }

    // 7. List all keys (empty prefix)
    {
        let (status, body) = dispatch_and_body(&pool, req("/list-all")).await;
        assert_eq!(status, 200);
        let keys: Vec<String> = serde_json::from_str(&body).unwrap();
        assert_eq!(keys.len(), 4);
        assert!(keys.contains(&"counter".to_string()));
        assert!(keys.contains(&"user.alice".to_string()));
        assert!(keys.contains(&"user.bob".to_string()));
        assert!(keys.contains(&"user.alice.age".to_string()));
    }

    // 8. Delete existing key returns true
    {
        let (status, body) = dispatch_and_body(&pool, req("/delete-exists")).await;
        assert_eq!(status, 200);
        assert_eq!(body, "true");
    }

    // 9. Delete missing key returns false
    {
        let (status, body) = dispatch_and_body(&pool, req("/delete-missing")).await;
        assert_eq!(status, 200);
        assert_eq!(body, "false");
    }

    // 10. List after delete — "user.bob" should be gone
    {
        let (status, body) = dispatch_and_body(&pool, req("/list-after-delete")).await;
        assert_eq!(status, 200);
        let keys: Vec<String> = serde_json::from_str(&body).unwrap();
        assert_eq!(keys.len(), 2);
        assert!(keys.contains(&"user.alice".to_string()));
        assert!(keys.contains(&"user.alice.age".to_string()));
        assert!(!keys.contains(&"user.bob".to_string()));
    }

    // 11. Overwrite value and read back
    {
        let (status, body) = dispatch_and_body(&pool, req("/overwrite")).await;
        assert_eq!(status, 200);
        assert_eq!(body, r#""Alice Updated""#);
    }

    pool.join();
}
