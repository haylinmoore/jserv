use anyhow::Error as AnyError;
use std::sync::Mutex;
use std::{path::Path, sync::Arc};
use url::Url;
use types;
use deno_console;
use deno_core::{ascii_str_include, JsRuntime, RuntimeOptions};
use deno_crypto;
use deno_fetch;
use deno_net;
use deno_url;
use deno_web;
use deno_webidl;
use ops;
use ops::streaming::{DispatchedRequest, RequestReceiver, StreamingResponse};
use tokio::sync::{mpsc, oneshot};
use tokio::task::LocalSet;

pub struct Permissions;

impl deno_fetch::FetchPermissions for Permissions {
    fn check_net_url(&mut self, _url: &Url, _api_name: &str) -> Result<(), AnyError> {
        Ok(())
    }

    fn check_read(&mut self, _p: &Path, _api_name: &str) -> Result<(), AnyError> {
        Ok(())
    }
}

impl deno_web::TimersPermission for Permissions {
    fn allow_hrtime(&mut self) -> bool {
        true
    }
}

impl deno_net::NetPermissions for Permissions {
    fn check_net<T: AsRef<str>>(
        &mut self,
        _host: &(T, Option<u16>),
        _api_name: &str,
    ) -> Result<(), deno_core::error::AnyError> {
        Ok(())
    }

    fn check_read(&mut self, _p: &Path, _api_name: &str) -> Result<(), deno_core::error::AnyError> {
        Ok(())
    }

    fn check_write(
        &mut self,
        _p: &Path,
        _api_name: &str,
    ) -> Result<(), deno_core::error::AnyError> {
        Ok(())
    }
}

// Load and evaluate a side module (no top-level await with custom async ops)
async fn load_side_module(
    runtime: &mut JsRuntime,
    module_name: &str,
    module_code: String,
) -> Result<(), AnyError> {
    let modurl = Url::parse(module_name)?;
    let mod_id = runtime
        .load_side_es_module_from_code(&modurl, module_code)
        .await?;

    runtime.mod_evaluate(mod_id).await?;

    Ok(())
}

/// Handle to a running JS isolate. Clone + Send — usable from any thread.
#[derive(Clone)]
pub struct RuntimeHandle {
    request_tx: mpsc::Sender<DispatchedRequest>,
    thread_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl RuntimeHandle {
    /// Dispatch a request and get back a streaming response.
    pub async fn dispatch(&self, req: types::Request) -> Result<StreamingResponse, AnyError> {
        let (response_tx, response_rx) = oneshot::channel();
        self.request_tx.send(DispatchedRequest { request: req, response_tx }).await
            .map_err(|_| anyhow::anyhow!("Runtime channel closed"))?;
        response_rx.await
            .map_err(|_| anyhow::anyhow!("Response channel closed"))
    }

    /// Shut down the runtime and wait for the JS thread to finish.
    /// Drops the request sender (closing the channel) and joins the thread.
    pub fn join(self) {
        drop(self.request_tx);
        if let Ok(mut guard) = self.thread_handle.lock() {
            if let Some(handle) = guard.take() {
                let _ = handle.join();
            }
        }
    }
}

/// Start a long-lived JS runtime on a dedicated thread.
pub fn create(user_script: String, request_buffer: usize) -> Result<RuntimeHandle, AnyError> {
    let (request_tx, request_rx) = mpsc::channel(request_buffer);

    let join_handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            if let Err(e) = run_isolate(user_script, request_rx).await {
                eprintln!("Runtime error: {}", e);
            }
        }));
    });

    Ok(RuntimeHandle {
        request_tx,
        thread_handle: Arc::new(Mutex::new(Some(join_handle))),
    })
}

/// Internal: run the JS isolate with the given request receiver.
async fn run_isolate(
    user_script: String,
    request_rx: mpsc::Receiver<DispatchedRequest>,
) -> Result<(), AnyError> {
    let fetch_options = deno_fetch::Options {
        ..Default::default()
    };

    let extensions = vec![
        deno_webidl::deno_webidl::init_ops_and_esm(),
        deno_url::deno_url::init_ops_and_esm(),
        deno_console::deno_console::init_ops_and_esm(),
        deno_web::deno_web::init_ops_and_esm::<Permissions>(
            Arc::new(deno_web::BlobStore::default()),
            None,
        ),
        deno_net::deno_net::init_ops_and_esm::<Permissions>(None, None),
        deno_fetch::deno_fetch::init_ops_and_esm::<Permissions>(fetch_options),
        deno_crypto::deno_crypto::init_ops_and_esm(None),
        ops::bootstrap::bootstrap::init_ops_and_esm(),
    ];

    let mut runtime = JsRuntime::new(RuntimeOptions {
        module_loader: None,
        extensions: extensions,
        ..Default::default()
    });

    runtime.op_state().borrow_mut().put(Permissions {});
    runtime.op_state().borrow_mut().put(RequestReceiver(request_rx));

    // Load the user module (defines serve(), no TLA with custom async ops)
    load_side_module(&mut runtime, "ttoef:/user.js", user_script).await?;

    // Load the main runner module. It has top-level await that uses our custom
    // async ops (op_send_body_chunk), so we must start evaluation and then drive
    // the event loop separately — mod_evaluate alone won't resolve custom async ops.
    let main_script = ascii_str_include!("../../js/runner.js");
    let modurl = Url::parse("ttoef:/main.js")?;
    let mod_id = runtime
        .load_side_es_module_from_code(&modurl, main_script.to_string())
        .await?;

    let eval_future = runtime.mod_evaluate(mod_id);

    // Drive the event loop, which resolves the module's TLA + our async ops
    runtime.run_event_loop(Default::default()).await?;

    // Module should be settled now
    eval_future.await?;

    Ok(())
}

/// Backward-compatible single-request runner.
/// Creates a temporary channel, sends one request, and runs the isolate.
pub async fn run(
    req: types::Request,
    user_script: String,
    response_tx: oneshot::Sender<StreamingResponse>,
) -> Result<(), AnyError> {
    let (request_tx, request_rx) = mpsc::channel(1);

    // Send the single request through the channel
    request_tx.send(DispatchedRequest {
        request: req,
        response_tx,
    }).await
        .map_err(|_| anyhow::anyhow!("Failed to send request"))?;

    // Drop sender so channel closes after one request
    drop(request_tx);

    // Run the isolate directly (caller provides the LocalSet)
    run_isolate(user_script, request_rx).await
}
