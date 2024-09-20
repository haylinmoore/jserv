use anyhow::Error as AnyError;
use http_body_util::BodyExt;
use hyper::Request;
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

    let path = req.uri().path().to_string();
    let host: String = "localhost".to_string();
    let method = req.method().to_string();
    let body = req.into_body().collect().await?.to_bytes().into();

    Ok(types::Request {
        headers: headers,
        host: host,
        path: path,
        method: method,
        body: body,
    })
}

pub async fn translate_to_hyper_response(
    resp: types::Response,
) -> Result<hyper::Response<http_body_util::Full<types::Bytes>>, AnyError> {

    let status = hyper::StatusCode::from_u16(resp.status as u16);

    if status.is_err() {
        return Err(AnyError::msg("Invalid status code"));
    }

    let mut builder = hyper::Response::builder().status(status.unwrap());

    for (key, value) in resp.headers {
        builder = builder.header(key, value);
    }

    let body = http_body_util::Full::new(resp.body);

    Ok(builder.body(body).unwrap())
}