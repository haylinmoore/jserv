use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::oneshot;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Response;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
mod hypertranslate;

async fn hello(
    req: hyper::Request<hyper::body::Incoming>,
    script_content: Arc<String>,
) -> Result<Response<hypertranslate::StreamingBody>, Infallible> {
    let (outer_tx, outer_rx) = oneshot::channel();
    let script_content_clone = Arc::clone(&script_content);

    let req = hypertranslate::translate_hyper_request(req).await;

    if req.is_err() {
        // Create a one-shot error body
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let _ = tx.send(bytes::Bytes::from("Error parsing request")).await;
        drop(tx);
        return Ok(Response::new(hypertranslate::StreamingBody::new(rx)));
    }

    let req = req.unwrap();

    tokio::task::spawn_blocking(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let local = tokio::task::LocalSet::new();

            let (response_tx, response_rx) = oneshot::channel();

            let run_handle = local.spawn_local(async move {
                if let Err(e) = runtime::run(req, script_content_clone.to_string(), response_tx).await {
                    eprintln!("Error during script execution: {}", e);
                }
            });

            // Wait for the head + body receiver from JS
            let streaming = local.run_until(async {
                response_rx.await
            }).await;

            match streaming {
                Ok(streaming) => {
                    // Send the streaming response to the outer handler
                    let _ = outer_tx.send(streaming);

                    // Keep the event loop alive until JS finishes streaming
                    local.run_until(async {
                        let _ = run_handle.await;
                    }).await;
                }
                Err(_) => {
                    eprintln!("Failed to receive streaming response from JS");
                }
            }
        });
    });

    // Wait for the streaming response from the inner runtime
    match outer_rx.await {
        Ok(streaming) => {
            let mut builder = Response::builder()
                .status(streaming.head.status as u16);

            for (key, value) in &streaming.head.headers {
                builder = builder.header(key.as_str(), value.as_str());
            }

            let body = hypertranslate::StreamingBody::new(streaming.body);
            Ok(builder.body(body).unwrap())
        }
        Err(_) => {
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
        eprintln!("Usage: <program> <path-to-js-file>");
        std::process::exit(1);
    }

    let file_path = &args[1];

    let script_content = match fs::read_to_string(file_path) {
        Ok(content) => Arc::new(content),
        Err(err) => {
            eprintln!("Error reading file {}: {}", file_path, err);
            std::process::exit(1);
        }
    };

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let listener = TcpListener::bind(addr).await?;
    println!("Listening on http://{}", addr);

    loop {
        let (stream, _) = listener.accept().await?;
        let script_content = Arc::clone(&script_content);

        let io = TokioIo::new(stream);

        tokio::task::spawn(async move {
            if let Err(err) = http1::Builder::new()
                .serve_connection(
                    io,
                    service_fn(move |req| hello(req, script_content.clone())),
                )
                .await
            {
                eprintln!("Error serving connection: {:?}", err);
            }
        });
    }
}
