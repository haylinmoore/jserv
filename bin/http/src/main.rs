use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Response;
use hyper_util::rt::TokioIo;
use ops::bootstrap::ScriptLogEntry;
use ops::kv::KvManager;
use ops::system_db::SystemDb;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{self, handshake::derive_accept_key, protocol::Role};

mod admin;
mod hypertranslate;

struct AdminConfig {
    system_db: Arc<SystemDb>,
    kv_manager: KvManager,
    token: Arc<String>,
    host: Arc<String>,
    error_tx: tokio::sync::broadcast::Sender<ScriptLogEntry>,
}

fn request_hostname(req: &hyper::Request<hyper::body::Incoming>) -> &str {
    let host = req
        .headers()
        .get("host")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    // Strip port
    host.split(':').next().unwrap_or(host)
}

async fn handle_request(
    req: hyper::Request<hyper::body::Incoming>,
    pool: Arc<runtime::RuntimePool>,
    admin: Option<Arc<AdminConfig>>,
) -> Result<Response<hypertranslate::StreamingBody>, Infallible> {
    // Admin intercept: match on hostname
    if let Some(ref admin) = admin {
        if request_hostname(&req) == admin.host.as_str() {
            return admin::handle_admin(
                req,
                &admin.system_db,
                &admin.kv_manager,
                &admin.token,
                &admin.error_tx,
            )
            .await;
        }
    }

    // WebSocket upgrade detection
    let is_ws = req
        .headers()
        .get("upgrade")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.eq_ignore_ascii_case("websocket"))
        .unwrap_or(false);

    if is_ws {
        return handle_websocket_upgrade(req, pool).await;
    }

    let req = hypertranslate::translate_hyper_request(req);

    match pool.dispatch(req).await {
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
            Ok(Response::builder()
                .status(500)
                .body(hypertranslate::StreamingBody::new(rx))
                .unwrap())
        }
    }
}

async fn handle_websocket_upgrade(
    req: hyper::Request<hyper::body::Incoming>,
    pool: Arc<runtime::RuntimePool>,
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
        if let Ok(streaming) = pool.dispatch(request).await {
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    let args: Vec<String> = env::args().collect();

    // Parse flags
    let mut workers: usize = 1;
    let mut listen_addr = String::from("127.0.0.1:3000");
    let mut admin_token: Option<String> = None;
    let mut admin_token_file: Option<String> = None;
    let mut admin_host = String::from("admin.localhost");
    let mut db_path: Option<PathBuf> = None;
    let mut positional = Vec::new();
    let mut i = 1;

    while i < args.len() {
        match args[i].as_str() {
            "--workers" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--workers requires a number");
                    std::process::exit(1);
                }
                workers = args[i].parse().unwrap_or_else(|_| {
                    eprintln!("--workers must be a positive integer");
                    std::process::exit(1);
                });
                if workers == 0 {
                    eprintln!("--workers must be at least 1");
                    std::process::exit(1);
                }
            }
            "--listen" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--listen requires an address");
                    std::process::exit(1);
                }
                listen_addr = args[i].clone();
            }
            "--admin-token" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--admin-token requires a value");
                    std::process::exit(1);
                }
                admin_token = Some(args[i].clone());
            }
            "--admin-token-file" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--admin-token-file requires a file path");
                    std::process::exit(1);
                }
                admin_token_file = Some(args[i].clone());
            }
            "--admin-host" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--admin-host requires a hostname");
                    std::process::exit(1);
                }
                admin_host = args[i].clone();
            }
            "--db" => {
                i += 1;
                if i >= args.len() {
                    eprintln!("--db requires a directory path");
                    std::process::exit(1);
                }
                db_path = Some(PathBuf::from(&args[i]));
            }
            _ => {
                positional.push(args[i].clone());
            }
        }
        i += 1;
    }

    // Resolve admin token from file if needed
    if admin_token.is_some() && admin_token_file.is_some() {
        eprintln!("Cannot use both --admin-token and --admin-token-file");
        std::process::exit(1);
    }
    if let Some(path) = admin_token_file {
        admin_token = Some(
            fs::read_to_string(&path)
                .unwrap_or_else(|e| {
                    eprintln!("Error reading token file {}: {}", path, e);
                    std::process::exit(1);
                })
                .trim()
                .to_string(),
        );
    }

    // Determine mode
    let (pool, admin): (Arc<runtime::RuntimePool>, Option<Arc<AdminConfig>>) =
        if let Some(data_dir) = db_path {
            // Dynamic mode: --db <dir>
            let token = admin_token.unwrap_or_else(|| {
                eprintln!("--admin-token is required in --db mode");
                std::process::exit(1);
            });

            let system_db = Arc::new(
                SystemDb::open(&data_dir.join("_system.redb")).unwrap_or_else(|e| {
                    eprintln!("Error opening system database: {}", e);
                    std::process::exit(1);
                }),
            );

            let kv_manager = KvManager::new(data_dir).unwrap_or_else(|e| {
                eprintln!("Error creating KV manager: {}", e);
                std::process::exit(1);
            });

            let (error_tx, _) = tokio::sync::broadcast::channel::<ScriptLogEntry>(128);

            let pool = Arc::new(
                runtime::create_pool(
                    kv_manager.clone(),
                    system_db.clone(),
                    64,
                    workers,
                    Some(error_tx.clone()),
                )
                .unwrap_or_else(|e| {
                    eprintln!("Error creating runtime pool: {}", e);
                    std::process::exit(1);
                }),
            );

            let admin = Arc::new(AdminConfig {
                system_db,
                kv_manager,
                token: Arc::new(token),
                host: Arc::new(admin_host.clone()),
                error_tx,
            });

            (pool, Some(admin))
        } else if !positional.is_empty() {
            // Single-file mode: jserv <script.js>
            let file_path = &positional[0];

            if workers > 1 {
                eprintln!("--workers is only supported with --db mode");
                std::process::exit(1);
            }

            let script = fs::read_to_string(file_path).unwrap_or_else(|e| {
                eprintln!("Error reading file {}: {}", file_path, e);
                std::process::exit(1);
            });

            let handle = runtime::create(script, 64).unwrap_or_else(|e| {
                eprintln!("Error creating runtime: {}", e);
                std::process::exit(1);
            });

            (Arc::new(runtime::RuntimePool::from_handle(handle)), None)
        } else {
            eprintln!("Usage: jserv <script.js>");
            eprintln!("       jserv --db <dir> --admin-token <token> | --admin-token-file <path>");
            eprintln!("             [--listen addr] [--workers N] [--admin-host host]");
            std::process::exit(1);
        };

    let addr: SocketAddr = listen_addr.parse()?;

    let listener = TcpListener::bind(addr).await?;
    if let Some(ref admin) = admin {
        println!(
            "Listening on http://{} ({} workers, admin at http://{}:{})",
            addr,
            pool.len(),
            admin.host,
            addr.port()
        );
    } else if pool.len() > 1 {
        println!("Listening on http://{} ({} workers)", addr, pool.len());
    } else {
        println!("Listening on http://{}", addr);
    }

    let shutdown = tokio::signal::ctrl_c();
    tokio::pin!(shutdown);

    loop {
        let stream = tokio::select! {
            result = listener.accept() => match result {
                Ok((stream, _)) => stream,
                Err(e) => {
                    eprintln!("Accept error: {}", e);
                    continue;
                }
            },
            _ = &mut shutdown => {
                eprintln!("Shutting down");
                break;
            }
        };
        let pool = Arc::clone(&pool);
        let admin = admin.clone();

        let io = TokioIo::new(stream);

        tokio::task::spawn(async move {
            if let Err(err) = http1::Builder::new()
                .serve_connection(
                    io,
                    service_fn(move |req| handle_request(req, Arc::clone(&pool), admin.clone())),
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

    Ok(())
}
