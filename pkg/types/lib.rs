pub use bytes::Bytes;

#[derive(Debug)]
pub struct Request {
    pub headers: Vec<(String, String)>,
    pub host: String,
    pub path: String,
    pub method: String,
    pub body: Bytes,
}

impl Default for Request {
    fn default() -> Self {
        Request {
            headers: vec![],
            body: Bytes::new(),
            path: "/".to_string(),
            host: "localhost".to_string(),
            method: "GET".to_string(),
        }
    }
}

#[derive(Debug)]
pub struct ResponseHead {
    pub headers: Vec<(String, String)>,
    pub status: u32,
}

#[derive(Debug)]
pub struct Response {
    pub headers: Vec<(String, String)>,
    pub status: u32,
    pub body: Bytes,
}

impl Response {
    pub fn from_error(e: impl std::fmt::Display) -> Self {
        Response {
            headers: vec![],
            status: 500,
            body: Bytes::from(format!("Error: {}", e)),
        }
    }
}

impl Default for Response {
    fn default() -> Self {
        Response {
            headers: vec![],
            status: 500,
            body: Bytes::from_static(b"Blank response"),
        }
    }
}