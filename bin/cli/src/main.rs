use anyhow::Error as AnyError;
use std::env;
use std::fs;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tokio::task::LocalSet;

fn main() -> Result<(), AnyError> {
    let args: Vec<String> = env::args().collect();

    if args.len() < 2 {
        eprintln!("Usage: {} <path-to-js-file>", args[0]);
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

    let rt = Builder::new_current_thread().enable_all().build().unwrap();

    let req = types::Request::default();

    rt.block_on(async {
        let (tx, rx) = oneshot::channel();
        let local = LocalSet::new();

        let run_handle =
            local.spawn_local(async move { runtime::run(req, script_content, tx).await });

        let streaming = local
            .run_until(async { rx.await.expect("Failed to receive streaming response") })
            .await;

        // Collect all body chunks
        let mut body = Vec::new();
        let mut body_rx = streaming.body;
        while let Some(chunk) = body_rx.recv().await {
            body.extend_from_slice(&chunk);
        }

        // Ensure the runtime finished
        local
            .run_until(async {
                if let Err(e) = run_handle.await.unwrap() {
                    eprintln!("Error during script execution: {}", e);
                    std::process::exit(1);
                }
            })
            .await;

        let resp = types::Response {
            status: streaming.head.status,
            headers: streaming.head.headers,
            body: types::Bytes::from(body),
        };

        println!("Response: {:?}", resp);
    });

    Ok(())
}
