use anyhow::Error as AnyError;
use std::env;
use std::fs;
use tokio::runtime::Builder;

fn main() -> Result<(), AnyError> {
    // Get the command line arguments
    let args: Vec<String> = env::args().collect();

    // Check if the user provided a file path
    if args.len() < 2 {
        eprintln!("Usage: {} <path-to-js-file>", args[0]);
        std::process::exit(1);
    }

    let file_path = &args[1];

    // Read the file contents
    let script_content = match fs::read_to_string(file_path) {
        Ok(content) => content,
        Err(err) => {
            eprintln!("Error reading file {}: {}", file_path, err);
            std::process::exit(1);
        }
    };

    // Create a single-threaded Tokio runtime
    let rt = Builder::new_current_thread().enable_all().build().unwrap();

    // Run the async block within the runtime
    let req = types::Request::default();

    rt.block_on(async {
        match runtime::run(req, script_content).await {
            Ok(resp) => {
                println!("Response: {:?}", resp);
            },
            Err(e) => {
                eprintln!("Error during script execution: {}", e);
                std::process::exit(1);
            }
        }
    });

    Ok(())
}
