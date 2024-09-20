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

// Helper function to load and evaluate a module
async fn load_and_run_module(
    runtime: &mut JsRuntime,
    module_name: &str,
    module_code: String,
) -> Result<(), AnyError> {
    let modurl = Url::parse(module_name)?;
    let mod_id = runtime
        .load_side_es_module_from_code(&modurl, module_code)
        .await?;

    let result = runtime.mod_evaluate(mod_id).await;

    if let Err(e) = result {
        return Err(AnyError::from(e));
    }

    Ok(())
}

pub async fn run(
    req: types::Request,
    user_script: String
) -> Result<types::Response, AnyError> {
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
    
    // Load and run the user.js module
    load_and_run_module(&mut runtime, "ttoef:/user.js", user_script).await?;

    // Main module that imports and runs the user.js main function
    let main_script = ascii_str_include!("../../gleam/runner.bundle.js");

    // Load and run the main module
    load_and_run_module(&mut runtime, "ttoef:/main.js", main_script.to_string()).await?;

    // Run the event loop
    if let Err(e) = runtime.run_event_loop(Default::default()).await {
        return Err(AnyError::from(e));
    }

    // Get the response from the runtime state
    let resp = runtime.op_state().borrow_mut().try_take::<types::Response>();

    if resp.is_none() {
        return Err(AnyError::msg("No response found in runtime state"));
    }

    Ok(resp.unwrap())
}
