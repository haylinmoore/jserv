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

/// Config-based routing tests using SystemDb. Single test function because V8
/// isolates on different threads within the same process can cause SIGSEGV
/// during teardown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_based_routing() {
    let dir = tempfile::tempdir().unwrap();
    let data_dir = dir.path().join("data");

    let system_db =
        Arc::new(ops::system_db::SystemDb::open(&data_dir.join("_system.redb")).unwrap());

    system_db
        .set_script(
            "example",
            "export function serve(request) { return new Response('hello from example', { status: 200 }); }",
        )
        .unwrap();
    system_db
        .set_script(
            "blog",
            "export function serve(request) { return new Response('hello from blog', { status: 200 }); }",
        )
        .unwrap();
    system_db
        .set_script(
            "api",
            "export function serve(request) { return new Response('api handler', { status: 200 }); }",
        )
        .unwrap();
    system_db
        .set_script(
            "default",
            "export function serve(request) { return new Response('default', { status: 200 }); }",
        )
        .unwrap();

    system_db
        .set_routes(&[
            ops::system_db::RouteEntry {
                host: Some("example.com".into()),
                path: None,
                script: "example".into(),
            },
            ops::system_db::RouteEntry {
                host: Some("blog.example.com".into()),
                path: Some("/api".into()),
                script: "api".into(),
            },
            ops::system_db::RouteEntry {
                host: Some("blog.example.com".into()),
                path: None,
                script: "blog".into(),
            },
            ops::system_db::RouteEntry {
                host: None,
                path: None,
                script: "default".into(),
            },
        ])
        .unwrap();

    let kv_manager = ops::kv::KvManager::new(data_dir).unwrap();
    let pool = runtime::create_pool(kv_manager, system_db, 32, 1).unwrap();

    // host_based_routing: example.com
    {
        let (status, body) = dispatch_and_body(
            &pool,
            Request {
                host: "example.com".into(),
                path: "/".into(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "hello from example");
    }

    // host_based_routing: blog.example.com (non-api path)
    {
        let (status, body) = dispatch_and_body(
            &pool,
            Request {
                host: "blog.example.com".into(),
                path: "/about".into(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "hello from blog");
    }

    // path_prefix_routing: blog.example.com /api/users
    {
        let (status, body) = dispatch_and_body(
            &pool,
            Request {
                host: "blog.example.com".into(),
                path: "/api/users".into(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "api handler");
    }

    // catch_all: unknown host falls through to default
    {
        let (status, body) = dispatch_and_body(
            &pool,
            Request {
                host: "unknown.com".into(),
                path: "/".into(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "default");
    }

    // host_with_port: example.com:3000 matches example.com (port stripped)
    {
        let (status, body) = dispatch_and_body(
            &pool,
            Request {
                host: "example.com:3000".into(),
                path: "/".into(),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(status, 200);
        assert_eq!(body, "hello from example");
    }

    pool.join();
}
