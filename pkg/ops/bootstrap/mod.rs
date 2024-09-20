use deno_core::{op2, extension, OpState};
use deno_core::v8;
use types::{self, Bytes};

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

#[op2(fast)]
pub fn op_put_body<'s> (
    _scope: &mut v8::HandleScope<'s>,
    state: &mut OpState,
    body: v8::Local<v8::Uint8Array>,
) -> () {
    
    let mut dest = vec![0; body.byte_length()];
    let _ = body.copy_contents(dest.as_mut_slice());

    state.put(Bytes::from(dest));

    ()
}

#[op2(fast)]
pub fn op_put_response<'s> (
    scope: &mut v8::HandleScope<'s>,
    state: &mut OpState,
    req: v8::Local<v8::Object>,
) -> () {

    let body = state.try_take().unwrap_or(Bytes::from_static(b"No body passed from v8"));

    let status = get_obj_property_i32(scope, req, "status");
    let headers = from_headers_object(scope, req);

    if status.is_none() || headers.is_none() {

        let response = types::Response {
            body: "Deformed response object sent from v8".into(),
            status: 500,
            headers: vec![],
        };

        state.put(response);
        return ();
    }

    let response = types::Response {
        body: body,
        status: status.unwrap(),
        headers: headers.unwrap(),
    };

    state.put(response);

    ()
}

fn from_headers_object<'s>(
    scope: &mut v8::HandleScope<'s>,
    obj: v8::Local<v8::Object>,
) -> Option<Vec<(String, String)>> {
    let headers_key = v8::String::new(scope, "headers").unwrap().into();
    let headers_obj = obj.get(scope, headers_key);
    if headers_obj.is_none() {
        return None;
    }

    let headers_obj = headers_obj.unwrap().to_object(scope);
    if headers_obj.is_none() {
        return None;
    }
    let headers_obj = headers_obj.unwrap();
    let headers = headers_obj.get_own_property_names(scope, v8::GetPropertyNamesArgs::default());
    if headers.is_none() {
        return None;
    }

    let headers = headers.unwrap();

    let mut headers_vec = vec![];

    for i in 0..headers.length() {
        let key = headers.get_index(scope, i).unwrap().to_string(scope);
        if key.is_none() {
            continue;
        }
        let key = key.unwrap();
        let value = headers_obj.get(scope, key.into()).unwrap().to_string(scope).unwrap().to_rust_string_lossy(scope);
        headers_vec.push((key.to_rust_string_lossy(scope), value));
    }

    Some(headers_vec)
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

fn get_obj_property_i32<'s>(
    scope: &mut v8::HandleScope<'s>,
    obj: v8::Local<v8::Object>,
    key: &str,
) -> Option<u32> {
    let key = v8::String::new(scope, key).unwrap().into();
    let value = obj.get(scope, key);
    if value.is_none() {
        return None;
    }
    let value = value.unwrap().to_uint32(scope);
    if value.is_none() {
        return None;
    }

    Some(value.unwrap().value())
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
    ops = [op_get_request, op_put_response, op_put_body],
    esm_entry_point = "ext:bootstrap/bootstrap/bootstrap.js",
    esm = ["bootstrap/bootstrap.js"],
);
