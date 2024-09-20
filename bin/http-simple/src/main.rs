use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::oneshot;

use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
mod hypertranslate;

// The handler function for incoming HTTP requests
async fn hello(
    req: Request<hyper::body::Incoming>,
    script_content: Arc<String>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    // Create a oneshot channel to communicate between threads
    let (tx, rx) = oneshot::channel();
    let script_content_clone = Arc::clone(&script_content);

    let req = hypertranslate::translate_hyper_request(req).await;

    if req.is_err() {
        return Ok(Response::new(Full::new(Bytes::from(
            "Error parsing request",
        ))));
    }

    let req = req.unwrap();

    // Spawn a new thread for JS execution
    tokio::task::spawn_blocking(move || {
        // Create a new Tokio runtime within the thread
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        // Run the JS script inside the Tokio runtime
        rt.block_on(async {
            let result = runtime::run(req, script_content_clone.to_string()).await;

            match result {
                Ok(resp) => {
                    let res = hypertranslate::translate_to_hyper_response(resp).await;

                    if let Ok(res) = res {
                        let _ = tx.send(res);
                    } else {
                        let _ = tx.send(Response::new(Full::new(Bytes::from("Error translating response to hyper"))));
                    }
                }
                Err(e) => {
                    let _ = tx.send(Response::new(Full::new(Bytes::from(format!("Error during script execution: {}", e)))));
                }
            }
        });
    });

    // Wait for the JS execution to complete
    let resp = rx.await;

    match resp {
        Ok(res) => Ok(res),
        Err(_) => Ok(Response::new(Full::new(Bytes::from("Error executing JS")))),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // Get the JS file path from command-line arguments
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: <program> <path-to-js-file>");
        std::process::exit(1);
    }

    let file_path = &args[1];

    // Read the JS file content on startup
    let script_content = match fs::read_to_string(file_path) {
        Ok(content) => Arc::new(content),
        Err(err) => {
            eprintln!("Error reading file {}: {}", file_path, err);
            std::process::exit(1);
        }
    };

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    // Bind to the address and start listening for connections
    let listener = TcpListener::bind(addr).await?;
    println!("Listening on http://{}", addr);

    // Start a loop to continuously accept incoming connections
    loop {
        let (stream, _) = listener.accept().await?;
        let script_content = Arc::clone(&script_content);

        // Use an adapter to access something implementing `tokio::io` traits as if they implement
        // `hyper::rt` IO traits.
        let io = TokioIo::new(stream);

        // Spawn a tokio task to serve multiple connections concurrently
        tokio::task::spawn(async move {
            // Finally, we bind the incoming connection to our `hello` service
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
