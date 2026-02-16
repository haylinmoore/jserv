use std::collections::HashMap;
use std::io::Write;

use types::Request;

fn write_script(dir: &std::path::Path, name: &str, content: &str) -> String {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    f.write_all(content.as_bytes()).unwrap();
    path.to_string_lossy().into()
}

async fn dispatch_and_body(handle: &runtime::RuntimeHandle, req: Request) -> (u32, String) {
    let streaming = handle.dispatch(req).await.unwrap();
    let status = streaming.head.status;
    let mut body = Vec::new();
    let mut body_rx = streaming.body;
    while let Some(chunk) = body_rx.recv().await {
        body.extend_from_slice(&chunk);
    }
    (status, String::from_utf8(body).unwrap())
}

/// Config-based routing tests. Single test function because V8 isolates on
/// different threads within the same process can cause SIGSEGV during teardown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn config_based_routing() {
    let dir = tempfile::tempdir().unwrap();

    let example_path = write_script(dir.path(), "example.js",
        "export function serve(request) { return new Response('hello from example', { status: 200 }); }"
    );

    let blog_path = write_script(dir.path(), "blog.js",
        "export function serve(request) { return new Response('hello from blog', { status: 200 }); }"
    );

    let api_path = write_script(
        dir.path(),
        "api.js",
        "export function serve(request) { return new Response('api handler', { status: 200 }); }",
    );

    let default_path = write_script(
        dir.path(),
        "default.js",
        "export function serve(request) { return new Response('default', { status: 200 }); }",
    );

    // Routes: specific hosts first, then catch-all. One host has no route
    // so it would 404 if there were no catch-all. We also include a "nomatch"
    // host route to test 404 behavior by sending a request to a path that
    // doesn't match any specific host (but falls through to catch-all).
    let routes = vec![
        runtime::RouteConfig {
            host: Some("example.com".into()),
            path: None,
            script_path: example_path,
        },
        runtime::RouteConfig {
            host: Some("blog.example.com".into()),
            path: Some("/api".into()),
            script_path: api_path,
        },
        runtime::RouteConfig {
            host: Some("blog.example.com".into()),
            path: None,
            script_path: blog_path,
        },
        // Catch-all (no host)
        runtime::RouteConfig {
            host: None,
            path: None,
            script_path: default_path,
        },
    ];

    let (handle, _reload_tx) = runtime::create_with_config(routes, HashMap::new(), 32).unwrap();

    // host_based_routing: example.com
    {
        let (status, body) = dispatch_and_body(
            &handle,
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
            &handle,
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
            &handle,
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
            &handle,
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
            &handle,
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

    handle.join();
}
