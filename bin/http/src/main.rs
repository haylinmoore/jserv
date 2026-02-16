use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::convert::Infallible;
use std::env;
use std::fs;
use std::hash::{Hash, Hasher};
use std::net::SocketAddr;
use std::path::Path;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Response;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{self, handshake::derive_accept_key, protocol::Role};
mod hypertranslate;

#[derive(Deserialize)]
struct Config {
    listen: Option<String>,
    #[serde(default)]
    namespaces: HashMap<String, String>,
    routes: Vec<ConfigRoute>,
}

#[derive(Deserialize)]
struct ConfigRoute {
    host: Option<String>,
    path: Option<String>,
    script: String,
}

async fn handle_request(
    req: hyper::Request<hyper::body::Incoming>,
    rt_handle: runtime::RuntimeHandle,
) -> Result<Response<hypertranslate::StreamingBody>, Infallible> {
    // WebSocket upgrade detection
    let is_ws = req
        .headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);

    if is_ws {
        return handle_websocket_upgrade(req, rt_handle).await;
    }

    let req = hypertranslate::translate_hyper_request(req);

    match rt_handle.dispatch(req).await {
        Ok(streaming) => {
            let mut builder = Response::builder().status(streaming.head.status as u16);

            for (key, value) in &streaming.head.headers {
                builder = builder.header(key.as_str(), value.as_str());
            }

            let body = hypertranslate::StreamingBody::new(streaming.body);
            Ok(builder.body(body).unwrap())
        }
        Err(e) => {
            eprintln!("Error dispatching request: {}", e);
            let (tx, rx) = tokio::sync::mpsc::channel(1);
            let _ = tx.send(bytes::Bytes::from("Error executing JS")).await;
            drop(tx);
            Ok(Response::new(hypertranslate::StreamingBody::new(rx)))
        }
    }
}

async fn handle_websocket_upgrade(
    req: hyper::Request<hyper::body::Incoming>,
    rt_handle: runtime::RuntimeHandle,
) -> Result<Response<hypertranslate::StreamingBody>, Infallible> {
    // Extract WebSocket key for accept header
    let ws_key = req
        .headers()
        .get("sec-websocket-key")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let accept_key = derive_accept_key(ws_key.as_bytes());

    // Extract request metadata before consuming the request
    let (parts, _body) = req.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let host = parts
        .headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost")
        .to_string();
    let mut headers = Vec::new();
    for (key, value) in &parts.headers {
        headers.push((
            key.as_str().to_string(),
            value.to_str().unwrap_or("").to_string(),
        ));
    }

    // Reconstruct the request so we can get the upgrade future
    let req = hyper::Request::from_parts(parts, _body);
    let on_upgrade = hyper::upgrade::on(req);

    // Create the incoming channel (WS client -> JS)
    let (in_tx, in_rx) = mpsc::channel::<Bytes>(32);

    // Build the types::Request that JS will see
    let request = types::Request {
        host: host.clone(),
        path: path.clone(),
        method: "GET".to_string(),
        headers,
        body: in_rx,
    };

    // Spawn bridge task
    tokio::spawn(async move {
        let upgraded = match on_upgrade.await {
            Ok(u) => u,
            Err(e) => {
                eprintln!("WebSocket upgrade failed: {}", e);
                return;
            }
        };

        let ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
            TokioIo::new(upgraded),
            Role::Server,
            None,
        )
        .await;
        let (mut ws_write, mut ws_read) = ws.split();

        // Reader task: WS frames -> in_tx (feeds op_read_request_body)
        tokio::spawn(async move {
            while let Some(Ok(msg)) = ws_read.next().await {
                match msg {
                    tungstenite::Message::Text(t) => {
                        if in_tx
                            .send(Bytes::from(t.as_bytes().to_vec()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    tungstenite::Message::Binary(b) => {
                        if in_tx.send(Bytes::from(b)).await.is_err() {
                            break;
                        }
                    }
                    tungstenite::Message::Close(_) => break,
                    _ => {}
                }
            }
            // in_tx dropped -> op_read_request_body returns null
        });

        // Dispatch to JS runtime and bridge outgoing
        if let Ok(streaming) = rt_handle.dispatch(request).await {
            let mut body_rx = streaming.body;
            while let Some(chunk) = body_rx.recv().await {
                let text = String::from_utf8_lossy(&chunk).into_owned();
                if ws_write
                    .send(tungstenite::Message::Text(text.into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            let _ = ws_write.close().await;
        }
    });

    // Return 101 Switching Protocols immediately
    let (tx, rx) = mpsc::channel::<Bytes>(1);
    drop(tx); // Empty body

    let resp = Response::builder()
        .status(101)
        .header("upgrade", "websocket")
        .header("connection", "upgrade")
        .header("sec-websocket-accept", accept_key)
        .body(hypertranslate::StreamingBody::new(rx))
        .unwrap();

    Ok(resp)
}

/// Hash the config file and all referenced scripts into a single u64.
fn hash_config_and_scripts(config_path: &str) -> Option<(u64, Config)> {
    let config_str = fs::read_to_string(config_path).ok()?;
    let config: Config = toml::from_str(&config_str).ok()?;

    let config_dir = Path::new(config_path).parent().unwrap_or(Path::new("."));
    let mut hasher = DefaultHasher::new();
    config_str.hash(&mut hasher);

    for route in &config.routes {
        let script_path = config_dir.join(&route.script);
        let code = fs::read_to_string(&script_path).ok()?;
        code.hash(&mut hasher);
    }

    Some((hasher.finish(), config))
}

/// Poll config + scripts every 15s and send ReloadCommand on change.
async fn watch_config(
    config_path: String,
    reload_tx: tokio::sync::mpsc::Sender<runtime::ReloadCommand>,
) {
    let mut last_hash = hash_config_and_scripts(&config_path).map(|(h, _)| h);

    loop {
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;

        let Some((new_hash, config)) = hash_config_and_scripts(&config_path) else {
            eprintln!("Warning: failed to read config for reload check");
            continue;
        };

        if Some(new_hash) == last_hash {
            continue;
        }
        last_hash = Some(new_hash);

        eprintln!("Config changed, reloading...");

        let config_dir = Path::new(&config_path).parent().unwrap_or(Path::new("."));
        let routes: Vec<runtime::RouteConfig> = config
            .routes
            .into_iter()
            .map(|r| runtime::RouteConfig {
                host: r.host,
                path: r.path,
                script_path: config_dir.join(&r.script).to_string_lossy().into(),
            })
            .collect();

        match runtime::build_reload(routes) {
            Ok(reload) => {
                if reload_tx.send(reload).await.is_err() {
                    eprintln!("Reload channel closed, stopping watcher");
                    return;
                }
            }
            Err(e) => {
                eprintln!("Failed to build reload: {}", e);
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: <program> <path-to-js-or-toml>");
        std::process::exit(1);
    }

    let file_path = &args[1];

    let (rt_handle, listen_addr) = if file_path.ends_with(".toml") {
        let config_str = fs::read_to_string(file_path).unwrap_or_else(|e| {
            eprintln!("Error reading config {}: {}", file_path, e);
            std::process::exit(1);
        });
        let config: Config = toml::from_str(&config_str).unwrap_or_else(|e| {
            eprintln!("Error parsing config {}: {}", file_path, e);
            std::process::exit(1);
        });
        let listen = config.listen.unwrap_or_else(|| "127.0.0.1:3000".into());

        // Resolve script paths relative to config file directory
        let config_dir = Path::new(file_path).parent().unwrap_or(Path::new("."));

        let namespaces: HashMap<String, String> = config
            .namespaces
            .into_iter()
            .map(|(name, path)| (name, config_dir.join(&path).to_string_lossy().into()))
            .collect();

        let routes: Vec<runtime::RouteConfig> = config
            .routes
            .into_iter()
            .map(|r| runtime::RouteConfig {
                host: r.host,
                path: r.path,
                script_path: config_dir.join(&r.script).to_string_lossy().into(),
            })
            .collect();

        let (handle, reload_tx) = runtime::create_with_config(routes, namespaces, 64).unwrap();

        // Spawn file watcher for hot-reload
        let config_path = file_path.to_string();
        tokio::spawn(async move {
            watch_config(config_path, reload_tx).await;
        });

        (handle, listen)
    } else {
        let script = fs::read_to_string(file_path).unwrap_or_else(|e| {
            eprintln!("Error reading file {}: {}", file_path, e);
            std::process::exit(1);
        });
        (
            runtime::create(script, 64).unwrap(),
            "127.0.0.1:3000".into(),
        )
    };

    let addr: SocketAddr = listen_addr.parse()?;

    let listener = TcpListener::bind(addr).await?;
    println!("Listening on http://{}", addr);

    loop {
        let (stream, _) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("Accept error: {}", e);
                continue;
            }
        };
        let rt_handle = rt_handle.clone();

        let io = TokioIo::new(stream);

        tokio::task::spawn(async move {
            if let Err(err) = http1::Builder::new()
                .serve_connection(
                    io,
                    service_fn(move |req| handle_request(req, rt_handle.clone())),
                )
                .with_upgrades()
                .await
            {
                // IncompleteMessage = client disconnected mid-response (normal)
                if !err.is_incomplete_message() {
                    eprintln!("Error serving connection: {:?}", err);
                }
            }
        });
    }
}
