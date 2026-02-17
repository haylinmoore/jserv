use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::rc::Rc;
use std::sync::Arc;

use bytes::Bytes;
use deno_core::v8;
use deno_core::{extension, op2, JsBuffer, OpState};
use serde::Deserialize;
use tokio::sync::broadcast;
use types;

use crate::streaming::{
    BodyStreamResource, RequestBodyResource, RequestReceiver, RequestResource, StreamingResponse,
};
use crate::system_db::SystemDb;

#[derive(Clone, Debug)]
pub struct ScriptLogEntry {
    pub script: String,
    pub message: String,
}

/// Newtype so OpState can store it
pub struct ErrorBroadcast(pub broadcast::Sender<ScriptLogEntry>);

pub fn hash_content(content: &str) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    content.hash(&mut hasher);
    format!("{:x}", hasher.finish())
}

#[op2]
#[smi]
pub async fn op_recv_request(state: Rc<RefCell<OpState>>) -> Result<u32, deno_error::JsErrorBox> {
    // Take the receiver out of OpState to avoid holding borrow across await
    let mut receiver = {
        let mut state = state.borrow_mut();
        state.try_take::<RequestReceiver>().ok_or_else(|| {
            deno_error::JsErrorBox::generic("RequestReceiver missing from OpState")
        })?
    };

    // Await next request from the channel
    let dispatched = receiver.0.recv().await;

    // Put receiver back regardless of result
    {
        let mut state = state.borrow_mut();
        state.put(receiver);
    }

    let dispatched =
        dispatched.ok_or_else(|| deno_error::JsErrorBox::generic("Request channel closed"))?;

    // Wrap request + response_tx in a RequestResource, add to resource table
    let resource = RequestResource {
        request: RefCell::new(Some(dispatched.request)),
        response_tx: RefCell::new(Some(dispatched.response_tx)),
    };

    let rid = {
        let mut state = state.borrow_mut();
        state.resource_table.add(resource)
    };

    Ok(rid)
}

#[op2]
pub fn op_get_request<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    state: &mut OpState,
    #[smi] rid: u32,
) -> v8::Local<'s, v8::Object> {
    let resource = state
        .resource_table
        .get::<RequestResource>(rid)
        .expect("RequestResource not found for rid");
    let req = resource.request.borrow_mut().take();

    if req.is_none() {
        return v8::Object::new(scope).into();
    }

    let req = req.unwrap();

    let obj = v8::Object::new(scope);

    set_obj_property_string(scope, obj, "host", &req.host);
    set_obj_property_string(scope, obj, "method", &req.method);
    set_obj_property_string(scope, obj, "path", &req.path);

    set_headers_object(scope, obj, req.headers);

    // Register the request body receiver as a resource so JS can stream it
    let body_resource = RequestBodyResource {
        receiver: RefCell::new(Some(req.body)),
    };
    let body_rid = state.resource_table.add(body_resource);
    let body_rid_key = v8::String::new(scope, "bodyRid").unwrap().into();
    let body_rid_val = v8::Integer::new(scope, body_rid as i32).into();
    obj.set(scope, body_rid_key, body_rid_val);

    obj.into()
}

#[op2]
#[string]
pub fn op_match_route(
    state: &mut OpState,
    #[string] host: &str,
    #[string] path: &str,
) -> Option<String> {
    if !state.has::<Arc<SystemDb>>() {
        // Single-file mode
        return Some("jserv:/user.js".to_string());
    }
    let system_db = state.borrow::<Arc<SystemDb>>();
    let mut routes = system_db.get_routes().ok()?;
    // Sort by specificity: routes with more constraints match first, catch-alls last
    routes.sort_by_key(|r| (r.host.is_none() as u8, r.path.is_none() as u8));
    let hostname = host.split(':').next().unwrap_or(host);
    for route in &routes {
        if let Some(ref h) = route.host {
            if h != hostname {
                continue;
            }
        }
        if let Some(ref p) = route.path {
            if !path.starts_with(p.as_str()) {
                continue;
            }
        }
        if let Ok(Some(source)) = system_db.get_script(&route.script) {
            let hash = hash_content(&source);
            return Some(format!("jserv:/script/{}/{}", route.script, hash));
        }
    }
    None
}

#[derive(Deserialize)]
pub struct StartResponseArgs {
    pub status: u32,
    pub headers: HashMap<String, String>,
}

#[op2]
#[smi]
pub fn op_start_response(
    state: &mut OpState,
    #[smi] req_rid: u32,
    #[serde] args: StartResponseArgs,
) -> u32 {
    let headers: Vec<(String, String)> = args.headers.into_iter().collect();
    let head = types::ResponseHead {
        status: args.status,
        headers,
    };

    let (body_tx, body_rx) = tokio::sync::mpsc::channel::<Bytes>(1);

    let streaming_resp = StreamingResponse {
        head,
        body: body_rx,
    };

    // Get RequestResource and take the response_tx
    let resource = state
        .resource_table
        .get::<RequestResource>(req_rid)
        .expect("RequestResource not found for rid");
    let response_tx = resource
        .response_tx
        .borrow_mut()
        .take()
        .expect("response_tx already taken from RequestResource");

    // Send head + body receiver via the oneshot
    let _ = response_tx.send(streaming_resp);

    // Drop the Rc before removing from table
    drop(resource);

    // Remove the RequestResource from resource table (it's consumed)
    let _ = state.resource_table.take_any(req_rid);

    // Register the body sender as a resource so JS can reference it by rid
    let body_resource = BodyStreamResource { sender: body_tx };
    state.resource_table.add(body_resource)
}

#[op2]
pub async fn op_send_body_chunk(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
    #[buffer] chunk: JsBuffer,
) -> Result<(), deno_error::JsErrorBox> {
    let sender = {
        let state = state.borrow();
        let resource = state
            .resource_table
            .get::<BodyStreamResource>(rid)
            .map_err(|e| deno_error::JsErrorBox::generic(e.to_string()))?;
        resource.sender.clone()
    };

    sender
        .send(Bytes::from(chunk.to_vec()))
        .await
        .map_err(|_| deno_error::JsErrorBox::generic("Body stream receiver dropped"))
}

#[op2(fast)]
pub fn op_finish_body(state: &mut OpState, #[smi] rid: u32) {
    // Dropping the resource drops the sender, which closes the channel
    let _ = state.resource_table.take_any(rid);
}

#[op2]
#[serde]
pub async fn op_read_request_body(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
) -> Result<Option<deno_core::ToJsBuffer>, deno_error::JsErrorBox> {
    let resource = {
        let state = state.borrow();
        state
            .resource_table
            .get::<RequestBodyResource>(rid)
            .map_err(|e| deno_error::JsErrorBox::generic(e.to_string()))?
    };

    let mut receiver =
        resource.receiver.borrow_mut().take().ok_or_else(|| {
            deno_error::JsErrorBox::generic("request body receiver already taken")
        })?;

    let chunk = receiver.recv().await;

    match chunk {
        Some(data) => {
            *resource.receiver.borrow_mut() = Some(receiver);
            Ok(Some(deno_core::ToJsBuffer::from(data.to_vec())))
        }
        None => {
            // Stream done — drop receiver and resource ref, then clean up
            drop(receiver);
            drop(resource);
            let mut state = state.borrow_mut();
            let _ = state.resource_table.take_any(rid);
            Ok(None)
        }
    }
}

fn set_headers_object<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    obj: v8::Local<v8::Object>,
    headers: Vec<(String, String)>,
) {
    let headers_obj = v8::Object::new(scope);

    for (key, value) in headers {
        set_obj_property_string(scope, headers_obj, &key, &value);
    }

    let headers_key = v8::String::new(scope, "headers").unwrap().into();

    obj.set(scope, headers_key, headers_obj.into());
}

fn set_obj_property_string<'s>(
    scope: &mut v8::PinScope<'s, '_>,
    obj: v8::Local<v8::Object>,
    key: &str,
    value: &str,
) {
    let s1 = v8::String::new(scope, key).unwrap().into();
    let s2 = v8::String::new(scope, value).unwrap().into();
    obj.set(scope, s1, s2);
}

#[op2(fast)]
fn op_report_script_error(state: &mut OpState, #[string] script: &str, #[string] message: &str) {
    if state.has::<ErrorBroadcast>() {
        let tx = state.borrow::<ErrorBroadcast>();
        let _ = tx.0.send(ScriptLogEntry {
            script: script.to_string(),
            message: message.to_string(),
        });
    }
}

/// Stub for op expected by deno_net's 02_tls.js but not provided by any extension crate.
#[op2]
#[serde]
pub fn op_tls_peer_certificate(
    #[smi] _rid: u32,
    _detailed: bool,
) -> Result<serde_json::Value, deno_error::JsErrorBox> {
    Err(deno_error::JsErrorBox::generic(
        "TLS peer certificate not supported",
    ))
}

extension!(
    bootstrap,
    ops = [
        op_recv_request,
        op_get_request,
        op_match_route,
        op_start_response,
        op_send_body_chunk,
        op_finish_body,
        op_read_request_body,
        op_report_script_error,
        op_tls_peer_certificate
    ],
    esm_entry_point = "ext:bootstrap/bootstrap/bootstrap.js",
    esm = ["bootstrap/bootstrap.js"],
);
