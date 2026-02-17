use anyhow::Error as AnyError;
use deno_core::{
    ascii_str_include, JsRuntime, ModuleLoadOptions, ModuleLoadReferrer, ModuleLoadResponse,
    ModuleLoader, ModuleSource, ModuleSourceCode, ModuleType, RuntimeOptions,
};
use deno_crypto;
use deno_fetch;
use deno_net;
use deno_web;
use deno_webidl;
use ops;
use ops::bootstrap::{ErrorBroadcast, ScriptLogEntry};
use ops::streaming::{DispatchedRequest, RequestReceiver, StreamingResponse};
use ops::system_db::SystemDb;
use std::borrow::Cow;
use std::path::Path;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::sync::Mutex;
use tokio::sync::{mpsc, oneshot};
use tokio::task::LocalSet;
use types;
use url::Url;

#[derive(Debug)]
struct AllowAllPermissionDescriptorParser;

impl deno_permissions::PermissionDescriptorParser for AllowAllPermissionDescriptorParser {
    fn parse_read_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::ReadDescriptor, deno_permissions::PathResolveError> {
        unreachable!()
    }
    fn parse_write_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::WriteDescriptor, deno_permissions::PathResolveError> {
        unreachable!()
    }
    fn parse_net_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::NetDescriptor, deno_permissions::NetDescriptorParseError> {
        unreachable!()
    }
    fn parse_import_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::ImportDescriptor, deno_permissions::NetDescriptorParseError> {
        unreachable!()
    }
    fn parse_env_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::EnvDescriptor, deno_permissions::EnvDescriptorParseError> {
        unreachable!()
    }
    fn parse_sys_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::SysDescriptor, deno_permissions::SysDescriptorParseError> {
        unreachable!()
    }
    fn parse_allow_run_descriptor(
        &self,
        _: &str,
    ) -> Result<
        deno_permissions::AllowRunDescriptorParseResult,
        deno_permissions::RunDescriptorParseError,
    > {
        unreachable!()
    }
    fn parse_deny_run_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::DenyRunDescriptor, deno_permissions::PathResolveError> {
        unreachable!()
    }
    fn parse_ffi_descriptor(
        &self,
        _: &str,
    ) -> Result<deno_permissions::FfiDescriptor, deno_permissions::PathResolveError> {
        unreachable!()
    }
    fn parse_path_query<'a>(
        &self,
        _: Cow<'a, Path>,
    ) -> Result<deno_permissions::PathQueryDescriptor<'a>, deno_permissions::PathResolveError> {
        unreachable!()
    }
    fn parse_special_file_descriptor<'a>(
        &self,
        _: deno_permissions::PathQueryDescriptor<'a>,
    ) -> Result<
        deno_permissions::SpecialFilePathQueryDescriptor<'a>,
        deno_permissions::PathResolveError,
    > {
        unreachable!()
    }
    fn parse_net_query(
        &self,
        _: &str,
    ) -> Result<deno_permissions::NetDescriptor, deno_permissions::NetDescriptorParseError> {
        unreachable!()
    }
    fn parse_run_query<'a>(
        &self,
        _: &'a str,
    ) -> Result<deno_permissions::RunQueryDescriptor<'a>, deno_permissions::RunDescriptorParseError>
    {
        unreachable!()
    }
}

/// Module loader that resolves `jserv:` URLs.
/// In dynamic mode (system_db is Some), it can load scripts from the database
/// when V8 requests a module not already in cache.
struct JservModuleLoader {
    system_db: Option<Arc<SystemDb>>,
}

impl ModuleLoader for JservModuleLoader {
    fn resolve(
        &self,
        specifier: &str,
        _referrer: &str,
        _kind: deno_core::ResolutionKind,
    ) -> Result<deno_core::ModuleSpecifier, deno_error::JsErrorBox> {
        if specifier.starts_with("jserv:") {
            Ok(
                Url::parse(specifier)
                    .map_err(|e| deno_error::JsErrorBox::generic(e.to_string()))?,
            )
        } else {
            Err(deno_error::JsErrorBox::generic(format!(
                "Cannot resolve module: {}",
                specifier
            )))
        }
    }

    fn load(
        &self,
        specifier: &deno_core::ModuleSpecifier,
        _maybe_referrer: Option<&ModuleLoadReferrer>,
        _options: ModuleLoadOptions,
    ) -> ModuleLoadResponse {
        let url = specifier.as_str();

        // Handle jserv:/script/{name}/{hash} URLs
        if let Some(system_db) = &self.system_db {
            if let Some(rest) = url.strip_prefix("jserv:/script/") {
                // Parse: name/hash
                if let Some(slash_pos) = rest.find('/') {
                    let name = &rest[..slash_pos];
                    match system_db.get_script(name) {
                        Ok(Some(source)) => {
                            return ModuleLoadResponse::Sync(Ok(ModuleSource::new(
                                ModuleType::JavaScript,
                                ModuleSourceCode::String(source.into()),
                                specifier,
                                None,
                            )));
                        }
                        Ok(None) => {
                            return ModuleLoadResponse::Sync(Err(deno_error::JsErrorBox::generic(
                                format!("Script not found in database: {}", name),
                            )));
                        }
                        Err(e) => {
                            return ModuleLoadResponse::Sync(Err(deno_error::JsErrorBox::generic(
                                format!("Error loading script {}: {}", name, e),
                            )));
                        }
                    }
                }
            }
        }

        ModuleLoadResponse::Sync(Err(deno_error::JsErrorBox::generic(format!(
            "Module not pre-loaded: {}",
            specifier
        ))))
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

fn build_extensions() -> Vec<deno_core::Extension> {
    let fetch_options = deno_fetch::Options {
        ..Default::default()
    };

    vec![
        deno_webidl::deno_webidl::init(),
        deno_web::deno_web::init(
            Arc::new(deno_web::BlobStore::default()),
            None,
            deno_web::InMemoryBroadcastChannel::default(),
        ),
        ops::stubs::deno_telemetry::init(),
        deno_net::deno_net::init(None, None),
        deno_fetch::deno_fetch::init(fetch_options),
        deno_crypto::deno_crypto::init(None),
        ops::bootstrap::bootstrap::init(),
        ops::kv::kv::init(),
        ops::image::image_ops::init(),
    ]
}

fn setup_permissions(runtime: &mut JsRuntime) {
    let perms = deno_permissions::PermissionsContainer::allow_all(Arc::new(
        AllowAllPermissionDescriptorParser,
    ));
    runtime.op_state().borrow_mut().put(perms);
}

/// Handle to a running JS isolate. Clone + Send -- usable from any thread.
#[derive(Clone)]
pub struct RuntimeHandle {
    request_tx: mpsc::Sender<DispatchedRequest>,
    thread_handle: Arc<Mutex<Option<std::thread::JoinHandle<()>>>>,
}

impl RuntimeHandle {
    /// Dispatch a request and get back a streaming response.
    pub async fn dispatch(&self, req: types::Request) -> Result<StreamingResponse, AnyError> {
        let (response_tx, response_rx) = oneshot::channel();
        self.request_tx
            .send(DispatchedRequest {
                request: req,
                response_tx,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Runtime channel closed"))?;
        response_rx
            .await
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

/// Start a long-lived JS runtime on a dedicated thread (single-file mode).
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

/// Pool of N runtime isolates with round-robin request dispatch.
pub struct RuntimePool {
    handles: Vec<RuntimeHandle>,
    next: AtomicUsize,
}

impl RuntimePool {
    /// Wrap a single RuntimeHandle (for single-script .js mode).
    pub fn from_handle(handle: RuntimeHandle) -> Self {
        Self {
            handles: vec![handle],
            next: AtomicUsize::new(0),
        }
    }

    /// Round-robin dispatch a request to the next isolate.
    pub async fn dispatch(
        &self,
        req: types::Request,
    ) -> Result<ops::streaming::StreamingResponse, AnyError> {
        let idx = self.next.fetch_add(1, Ordering::Relaxed) % self.handles.len();
        self.handles[idx].dispatch(req).await
    }

    /// Shut down all isolates and wait for threads to finish.
    pub fn join(self) {
        for handle in self.handles {
            handle.join();
        }
    }

    /// Number of worker isolates in the pool.
    pub fn len(&self) -> usize {
        self.handles.len()
    }
}

/// Create a pool of N isolates for dynamic (DB-backed) mode.
pub fn create_pool(
    kv_manager: ops::kv::KvManager,
    system_db: Arc<SystemDb>,
    request_buffer: usize,
    workers: usize,
    error_tx: Option<tokio::sync::broadcast::Sender<ScriptLogEntry>>,
) -> Result<RuntimePool, AnyError> {
    let mut handles = Vec::with_capacity(workers);

    for _ in 0..workers {
        let kv = kv_manager.clone();
        let sdb = system_db.clone();
        let etx = error_tx.clone();

        let (request_tx, request_rx) = mpsc::channel(request_buffer);

        let join_handle = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();

            let local = LocalSet::new();
            rt.block_on(local.run_until(async {
                if let Err(e) = run_isolate_dynamic(request_rx, kv, sdb, etx).await {
                    eprintln!("Runtime error: {}", e);
                }
            }));
        });

        handles.push(RuntimeHandle {
            request_tx,
            thread_handle: Arc::new(Mutex::new(Some(join_handle))),
        });
    }

    Ok(RuntimePool {
        handles,
        next: AtomicUsize::new(0),
    })
}

/// Internal: run the JS isolate in single-file mode.
async fn run_isolate(
    user_script: String,
    request_rx: mpsc::Receiver<DispatchedRequest>,
) -> Result<(), AnyError> {
    let extensions = build_extensions();

    let mut runtime = JsRuntime::new(RuntimeOptions {
        module_loader: Some(Rc::new(JservModuleLoader { system_db: None })),
        extensions,
        ..Default::default()
    });

    setup_permissions(&mut runtime);
    runtime
        .op_state()
        .borrow_mut()
        .put(RequestReceiver(request_rx));

    // Load the user module (defines serve(), no TLA with custom async ops)
    load_side_module(&mut runtime, "jserv:/user.js", user_script).await?;

    // Load the main runner module. It has top-level await that uses our custom
    // async ops (op_send_body_chunk), so we must start evaluation and then drive
    // the event loop separately -- mod_evaluate alone won't resolve custom async ops.
    let main_script = ascii_str_include!("../../js/runner.js");
    let modurl = Url::parse("jserv:/main.js")?;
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

/// Internal: run the JS isolate in dynamic (DB-backed) mode.
/// No user scripts are pre-loaded; runner.js uses import() to load them
/// on demand via JservModuleLoader which reads from SystemDb.
async fn run_isolate_dynamic(
    request_rx: mpsc::Receiver<DispatchedRequest>,
    kv_manager: ops::kv::KvManager,
    system_db: Arc<SystemDb>,
    error_tx: Option<tokio::sync::broadcast::Sender<ScriptLogEntry>>,
) -> Result<(), AnyError> {
    let extensions = build_extensions();

    let mut runtime = JsRuntime::new(RuntimeOptions {
        module_loader: Some(Rc::new(JservModuleLoader {
            system_db: Some(system_db.clone()),
        })),
        extensions,
        ..Default::default()
    });

    setup_permissions(&mut runtime);
    runtime
        .op_state()
        .borrow_mut()
        .put(RequestReceiver(request_rx));
    runtime.op_state().borrow_mut().put(kv_manager);
    runtime.op_state().borrow_mut().put(system_db);
    if let Some(tx) = error_tx {
        runtime.op_state().borrow_mut().put(ErrorBroadcast(tx));
    }

    // Load runner.js — no user scripts pre-loaded
    let main_script = ascii_str_include!("../../js/runner.js");
    let modurl = Url::parse("jserv:/main.js")?;
    let mod_id = runtime
        .load_side_es_module_from_code(&modurl, main_script.to_string())
        .await?;

    let _eval_future = runtime.mod_evaluate(mod_id);
    runtime.run_event_loop(Default::default()).await?;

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
    request_tx
        .send(DispatchedRequest {
            request: req,
            response_tx,
        })
        .await
        .map_err(|_| anyhow::anyhow!("Failed to send request"))?;

    // Drop sender so channel closes after one request
    drop(request_tx);

    // Run the isolate directly (caller provides the LocalSet)
    run_isolate(user_script, request_rx).await
}
