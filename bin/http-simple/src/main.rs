use std::convert::Infallible;
use std::env;
use std::fs;
use std::net::SocketAddr;

use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::Response;
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;
mod hypertranslate;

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
        eprintln!("Usage: <program> <path-to-js-file>");
        std::process::exit(1);
    }

    let file_path = &args[1];

    let script_content = match fs::read_to_string(file_path) {
        Ok(content) => content,
        Err(err) => {
            eprintln!("Error reading file {}: {}", file_path, err);
            std::process::exit(1);
        }
    };

    let rt_handle = runtime::create(script_content, 64).unwrap();

    let addr = SocketAddr::from(([127, 0, 0, 1], 3000));

    let listener = TcpListener::bind(addr).await?;
    println!("Listening on http://{}", addr);

    loop {
        let (stream, _) = listener.accept().await?;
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
