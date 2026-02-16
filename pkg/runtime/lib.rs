use anyhow::Error as AnyError;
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
use tokio::sync::oneshot;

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

pub async fn run(
    req: types::Request,
    user_script: String,
    response_tx: oneshot::Sender<ops::streaming::StreamingResponse>,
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
    runtime.op_state().borrow_mut().put(req);
    runtime.op_state().borrow_mut().put(ops::streaming::ResponseHeadSender(response_tx));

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
