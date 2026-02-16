use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

use anyhow::Error as AnyError;
use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use hyper::Request;
use tokio::sync::mpsc;
use types;

pub async fn translate_hyper_request(
    req: Request<hyper::body::Incoming>,
) -> Result<types::Request, AnyError> {
    let mut headers = Vec::new();
    for (key, value) in req.headers() {
        headers.push((
            key.as_str().to_string(),
            value.to_str().unwrap().to_string(),
        ));
    }

    let path = req.uri().path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| req.uri().path().to_string());
    let host = req.headers()
        .get("host")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .or_else(|| req.uri().host().map(|h| {
            match req.uri().port() {
                Some(port) => format!("{}:{}", h, port),
                None => h.to_string(),
            }
        }))
        .unwrap_or_else(|| "localhost".to_string());
    let method = req.method().to_string();
    let body = req.into_body().collect().await?.to_bytes().into();

    Ok(types::Request {
        headers,
        host,
        path,
        method,
        body,
    })
}

pub struct StreamingBody {
    receiver: mpsc::Receiver<Bytes>,
}

impl StreamingBody {
    pub fn new(receiver: mpsc::Receiver<Bytes>) -> Self {
        Self { receiver }
    }
}

impl Body for StreamingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.receiver.poll_recv(cx) {
            Poll::Ready(Some(chunk)) => Poll::Ready(Some(Ok(Frame::data(chunk)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
