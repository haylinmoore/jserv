use std::cell::RefCell;

use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

pub struct StreamingResponse {
    pub head: types::ResponseHead,
    pub body: mpsc::Receiver<Bytes>,
}

/// What Rust sends to JS through the dispatch channel.
pub struct DispatchedRequest {
    pub request: types::Request,
    pub response_tx: oneshot::Sender<StreamingResponse>,
}

/// Stored in OpState (one per runtime). op_recv_request reads from this.
pub struct RequestReceiver(pub mpsc::Receiver<DispatchedRequest>);

/// Stored in OpState (one per runtime). op_match_route reads from this.
/// If absent, single-script mode is assumed.
#[derive(Clone)]
pub struct RouteTable(pub Vec<RouteEntry>);

#[derive(Clone)]
pub struct RouteEntry {
    pub host: Option<String>,
    pub path: Option<String>,
    pub module_url: String,
}

/// Per-request state in the resource table (one per in-flight request).
/// Uses RefCell<Option<T>> because resource_table.get() returns Rc<T>
/// and we need to take fields out once.
pub struct RequestResource {
    pub request: RefCell<Option<types::Request>>,
    pub response_tx: RefCell<Option<oneshot::Sender<StreamingResponse>>>,
}

impl deno_core::Resource for RequestResource {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "request".into()
    }
}

pub struct BodyStreamResource {
    pub sender: mpsc::Sender<Bytes>,
}

impl deno_core::Resource for BodyStreamResource {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "bodyStream".into()
    }
}

pub struct RequestBodyResource {
    pub receiver: RefCell<Option<mpsc::Receiver<Bytes>>>,
}

impl deno_core::Resource for RequestBodyResource {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "requestBody".into()
    }
}
