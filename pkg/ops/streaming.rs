use bytes::Bytes;
use tokio::sync::{mpsc, oneshot};

pub struct StreamingResponse {
    pub head: types::ResponseHead,
    pub body: mpsc::Receiver<Bytes>,
}

pub struct ResponseHeadSender(pub oneshot::Sender<StreamingResponse>);

pub struct BodyStreamResource {
    pub sender: mpsc::Sender<Bytes>,
}

impl deno_core::Resource for BodyStreamResource {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "bodyStream".into()
    }
}
