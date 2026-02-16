use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;

use bytes::Bytes;
use deno_core::{op2, extension, JsBuffer, OpState};
use deno_core::v8;
use serde::Deserialize;
use types;

use crate::streaming::{BodyStreamResource, ResponseHeadSender, StreamingResponse};

#[op2]
pub fn op_get_request<'s>(
    scope: &mut v8::HandleScope<'s>,
    state: &mut OpState,
) -> v8::Local<'s, v8::Object> {

    let req = state.try_take::<types::Request>();

    if req.is_none() {
        return v8::Object::new(scope).into();
    }

    let req = req.unwrap();

    let obj = v8::Object::new(scope);

    set_obj_property_string(scope, obj, "host", &req.host);
    set_obj_property_string(scope, obj, "method", &req.method);
    set_obj_property_string(scope, obj, "path", &req.path);

    let headers = vec![
        ("Content-Type".to_string(), "application/json".to_string()),
    ];

    set_headers_object(scope, obj, headers);

    obj.into()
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
    #[serde] args: StartResponseArgs,
) -> u32 {
    let headers: Vec<(String, String)> = args.headers.into_iter().collect();
    let head = types::ResponseHead { status: args.status, headers };

    let (body_tx, body_rx) = tokio::sync::mpsc::channel::<Bytes>(1);

    let streaming_resp = StreamingResponse {
        head,
        body: body_rx,
    };

    // Send head + body receiver via the oneshot
    let sender = state.try_take::<ResponseHeadSender>()
        .expect("ResponseHeadSender missing from OpState");
    let _ = sender.0.send(streaming_resp);

    // Register the body sender as a resource so JS can reference it by rid
    let resource = BodyStreamResource { sender: body_tx };
    state.resource_table.add(resource)
}

#[op2(async)]
pub async fn op_send_body_chunk(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
    #[buffer] chunk: JsBuffer,
) -> Result<(), deno_core::error::AnyError> {
    let sender = {
        let state = state.borrow();
        let resource = state.resource_table.get::<BodyStreamResource>(rid)?;
        resource.sender.clone()
    };

    sender.send(Bytes::from(chunk.to_vec())).await
        .map_err(|_| deno_core::error::generic_error("Body stream receiver dropped"))
}

#[op2(fast)]
pub fn op_finish_body(
    state: &mut OpState,
    #[smi] rid: u32,
) {
    // Dropping the resource drops the sender, which closes the channel
    let _ = state.resource_table.take_any(rid);
}

fn set_headers_object<'s>(
    scope: &mut v8::HandleScope<'s>,
    obj: v8::Local<v8::Object>,
    headers: Vec<(String, String)>,
) {
    let headers_obj = v8::Object::new(scope);

    for (key, value) in headers {
        set_obj_property_string(scope, headers_obj, &key, &value);
    }

    let headers_key = v8::String::new(scope, "headers").unwrap().into();

    obj.set(scope,
        headers_key,
        headers_obj.into()
    );
}

fn set_obj_property_string<'s>(
    scope: &mut v8::HandleScope<'s>,
    obj: v8::Local<v8::Object>,
    key: &str,
    value: &str,
) {
    let s1 = v8::String::new(scope, key).unwrap().into();
    let s2 = v8::String::new(scope, value).unwrap().into();
    obj.set(scope,
        s1,
        s2
    );
}

extension!(
    bootstrap,
    ops = [op_get_request, op_start_response, op_send_body_chunk, op_finish_body],
    esm_entry_point = "ext:bootstrap/bootstrap/bootstrap.js",
    esm = ["bootstrap/bootstrap.js"],
);
