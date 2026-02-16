use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Response;
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::TcpListener;
mod hypertranslate;

#[derive(Deserialize)]
struct Config {
    listen: Option<String>,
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
    let req = hypertranslate::translate_hyper_request(req).await;

    if req.is_err() {
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let _ = tx.send(bytes::Bytes::from("Error parsing request")).await;
        drop(tx);
        return Ok(Response::new(hypertranslate::StreamingBody::new(rx)));
    }

    let req = req.unwrap();

    match rt_handle.dispatch(req).await {
        Ok(streaming) => {
            let mut builder = Response::builder()
                .status(streaming.head.status as u16);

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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: <program> <path-to-js-or-toml>");
        std::process::exit(1);
    }

    let file_path = &args[1];

    let (rt_handle, listen_addr) = if file_path.ends_with(".toml") {
        let config_str = fs::read_to_string(file_path)
            .unwrap_or_else(|e| {
                eprintln!("Error reading config {}: {}", file_path, e);
                std::process::exit(1);
            });
        let config: Config = toml::from_str(&config_str)
            .unwrap_or_else(|e| {
                eprintln!("Error parsing config {}: {}", file_path, e);
                std::process::exit(1);
            });
        let listen = config.listen.unwrap_or_else(|| "127.0.0.1:3000".into());

        // Resolve script paths relative to config file directory
        let config_dir = Path::new(file_path).parent().unwrap_or(Path::new("."));
        let routes: Vec<runtime::RouteConfig> = config.routes.into_iter().map(|r| {
            runtime::RouteConfig {
                host: r.host,
                path: r.path,
                script_path: config_dir.join(&r.script).to_string_lossy().into(),
            }
        }).collect();

        (runtime::create_with_config(routes, 64).unwrap(), listen)
    } else {
        let script = fs::read_to_string(file_path)
            .unwrap_or_else(|e| {
                eprintln!("Error reading file {}: {}", file_path, e);
                std::process::exit(1);
            });
        (runtime::create(script, 64).unwrap(), "127.0.0.1:3000".into())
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
                .await
            {
                eprintln!("Error serving connection: {:?}", err);
            }
        });
    }
}
