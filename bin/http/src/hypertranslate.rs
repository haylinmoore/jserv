use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use hyper::Request;
use tokio::sync::mpsc;
use types;

pub fn translate_hyper_request(req: Request<hyper::body::Incoming>) -> types::Request {
    let (parts, incoming) = req.into_parts();

    let mut headers = Vec::new();
    for (key, value) in &parts.headers {
        headers.push((
            key.as_str().to_string(),
            value.to_str().unwrap().to_string(),
        ));
    }

    let path = parts
        .uri
        .path_and_query()
        .map(|pq| pq.as_str().to_string())
        .unwrap_or_else(|| parts.uri.path().to_string());
    let host = parts
        .headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .or_else(|| {
            parts.uri.host().map(|h| match parts.uri.port() {
                Some(port) => format!("{}:{}", h, port),
                None => h.to_string(),
            })
        })
        .unwrap_or_else(|| "localhost".to_string());
    let method = parts.method.to_string();

    let (body_tx, body_rx) = mpsc::channel::<Bytes>(1);

    tokio::spawn(async move {
        let mut incoming = incoming;
        while let Some(frame_result) = incoming.frame().await {
            match frame_result {
                Ok(frame) => {
                    if let Ok(data) = frame.into_data() {
                        if body_tx.send(data).await.is_err() {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
    });

    types::Request {
        headers,
        host,
        path,
        method,
        body: body_rx,
    }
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
