use std::convert::Infallible;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::Response;
use ops::bootstrap::ScriptLogEntry;
use ops::kv::KvManager;
use ops::system_db::SystemDb;
use tokio::sync::{broadcast, mpsc};

use crate::hypertranslate::StreamingBody;

const ADMIN_UI_HTML: &str = include_str!("admin_ui.html");

fn json_response(status: u16, body: &str) -> Response<StreamingBody> {
    let (tx, rx) = mpsc::channel(1);
    let bytes = Bytes::from(body.to_string());
    tokio::spawn(async move {
        let _ = tx.send(bytes).await;
    });
    Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(StreamingBody::new(rx))
        .unwrap()
}

fn text_response(status: u16, body: &str) -> Response<StreamingBody> {
    let (tx, rx) = mpsc::channel(1);
    let bytes = Bytes::from(body.to_string());
    tokio::spawn(async move {
        let _ = tx.send(bytes).await;
    });
    Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(StreamingBody::new(rx))
        .unwrap()
}

fn html_response(body: &str) -> Response<StreamingBody> {
    let (tx, rx) = mpsc::channel(1);
    let bytes = Bytes::from(body.to_string());
    tokio::spawn(async move {
        let _ = tx.send(bytes).await;
    });
    Response::builder()
        .status(200)
        .header("content-type", "text/html; charset=utf-8")
        .body(StreamingBody::new(rx))
        .unwrap()
}

fn empty_response(status: u16) -> Response<StreamingBody> {
    let (tx, rx) = mpsc::channel(1);
    drop(tx);
    Response::builder()
        .status(status)
        .body(StreamingBody::new(rx))
        .unwrap()
}

async fn read_body(req: hyper::Request<hyper::body::Incoming>) -> Result<Vec<u8>, String> {
    let body = req
        .into_body()
        .collect()
        .await
        .map_err(|e| format!("Failed to read body: {}", e))?;
    Ok(body.to_bytes().to_vec())
}

/// Handle an admin request. The caller has already matched the Host header.
pub async fn handle_admin(
    req: hyper::Request<hyper::body::Incoming>,
    system_db: &SystemDb,
    kv_manager: &KvManager,
    admin_token: &str,
    error_tx: &broadcast::Sender<ScriptLogEntry>,
) -> Result<Response<StreamingBody>, Infallible> {
    let path = req.uri().path().to_string();

    // Serve admin UI without auth
    if path == "/" {
        return Ok(html_response(ADMIN_UI_HTML));
    }

    // All API endpoints require auth
    if !path.starts_with("/api/") {
        return Ok(empty_response(404));
    }

    // Check auth: header OR query param ?token=...
    let header_auth = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let query_token = req.uri().query().and_then(|q| {
        q.split('&')
            .find_map(|pair| pair.strip_prefix("token="))
            .map(|v| v.to_string())
    });

    let expected = format!("Bearer {}", admin_token);
    let authed = header_auth == expected || query_token.as_deref() == Some(admin_token);

    if !authed {
        return Ok(json_response(401, r#"{"error":"Unauthorized"}"#));
    }

    let method = req.method().clone();
    let api_path = path.strip_prefix("/api/").unwrap();

    Ok(handle_api_request(method, api_path, req, system_db, kv_manager, error_tx).await)
}

async fn handle_api_request(
    method: hyper::Method,
    api_path: &str,
    req: hyper::Request<hyper::body::Incoming>,
    system_db: &SystemDb,
    kv_manager: &KvManager,
    error_tx: &broadcast::Sender<ScriptLogEntry>,
) -> Response<StreamingBody> {
    // Scripts endpoints
    if api_path == "scripts" {
        if method == hyper::Method::GET {
            return match system_db.list_scripts() {
                Ok(names) => json_response(200, &serde_json::to_string(&names).unwrap()),
                Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            };
        }
        return empty_response(405);
    }

    if let Some(rest) = api_path.strip_prefix("scripts/") {
        if rest.is_empty() {
            return empty_response(400);
        }

        // scripts/:name/logs — SSE error stream
        if let Some(name) = rest.strip_suffix("/logs") {
            if name.is_empty() {
                return empty_response(400);
            }
            if method == hyper::Method::GET {
                return handle_script_logs(name, error_tx);
            }
            return empty_response(405);
        }

        // scripts/:name/routes
        if let Some(name) = rest.strip_suffix("/routes") {
            if name.is_empty() {
                return empty_response(400);
            }
            return handle_script_routes(method, name, req, system_db).await;
        }

        // scripts/:name
        let name = rest;
        match method {
            ref m if m == hyper::Method::GET => {
                return match system_db.get_script(name) {
                    Ok(Some(source)) => text_response(200, &source),
                    Ok(None) => empty_response(404),
                    Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
                };
            }
            ref m if m == hyper::Method::PUT => {
                let body = match read_body(req).await {
                    Ok(b) => b,
                    Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
                };
                let code = String::from_utf8_lossy(&body).to_string();
                return match system_db.set_script(name, &code) {
                    Ok(()) => json_response(200, r#"{"ok":true}"#),
                    Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
                };
            }
            ref m if m == hyper::Method::DELETE => {
                return match system_db.delete_script(name) {
                    Ok(true) => {
                        // Cascade-delete routes for this script
                        if let Ok(routes) = system_db.get_routes() {
                            let filtered: Vec<_> =
                                routes.into_iter().filter(|r| r.script != name).collect();
                            let _ = system_db.set_routes(&filtered);
                        }
                        json_response(200, r#"{"deleted":true}"#)
                    }
                    Ok(false) => empty_response(404),
                    Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
                };
            }
            _ => return empty_response(405),
        }
    }

    // Routes endpoints
    if api_path == "routes" {
        match method {
            ref m if m == hyper::Method::GET => {
                return match system_db.get_routes() {
                    Ok(routes) => json_response(200, &serde_json::to_string(&routes).unwrap()),
                    Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
                };
            }
            ref m if m == hyper::Method::PUT => {
                let body = match read_body(req).await {
                    Ok(b) => b,
                    Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
                };
                let routes: Vec<ops::system_db::RouteEntry> = match serde_json::from_slice(&body) {
                    Ok(r) => r,
                    Err(e) => {
                        return json_response(400, &format!(r#"{{"error":"{}"}}"#, e));
                    }
                };
                return match system_db.set_routes(&routes) {
                    Ok(()) => json_response(200, r#"{"ok":true}"#),
                    Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
                };
            }
            _ => return empty_response(405),
        }
    }

    // KV endpoints
    if api_path == "kv" {
        if method == hyper::Method::GET {
            let namespaces = kv_manager.list_namespaces();
            return json_response(200, &serde_json::to_string(&namespaces).unwrap());
        }
        return empty_response(405);
    }

    if let Some(kv_rest) = api_path.strip_prefix("kv/") {
        return handle_kv_api(method, kv_rest, req, kv_manager).await;
    }

    empty_response(404)
}

async fn handle_kv_api(
    method: hyper::Method,
    kv_path: &str,
    req: hyper::Request<hyper::body::Incoming>,
    kv_manager: &KvManager,
) -> Response<StreamingBody> {
    let parts: Vec<&str> = kv_path.splitn(3, '/').collect();

    if parts.len() < 2 {
        return empty_response(400);
    }

    let namespace = parts[0];

    // GET /api/kv/:ns/keys
    if parts.len() == 2 && parts[1] == "keys" {
        if method == hyper::Method::GET {
            return match kv_manager.admin_kv_list(namespace, "") {
                Ok(keys) => json_response(200, &serde_json::to_string(&keys).unwrap()),
                Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            };
        }
        return empty_response(405);
    }

    // Re-parse for get/set/delete with key
    let rest = &kv_path[namespace.len() + 1..]; // skip "ns/"

    if let Some(key) = rest.strip_prefix("get/") {
        if method == hyper::Method::GET {
            return match kv_manager.admin_kv_get(namespace, key) {
                Ok(val) => json_response(200, &serde_json::to_string(&val).unwrap()),
                Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            };
        }
        return empty_response(405);
    }

    if let Some(key) = rest.strip_prefix("set/") {
        if method == hyper::Method::PUT {
            let body = match read_body(req).await {
                Ok(b) => b,
                Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
            };
            let payload: serde_json::Value = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
            };
            let value = if let Some(v) = payload.get("value") {
                v.clone()
            } else {
                payload
            };
            return match kv_manager.admin_kv_set(namespace, key, &value) {
                Ok(()) => json_response(200, r#"{"ok":true}"#),
                Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            };
        }
        return empty_response(405);
    }

    // DELETE /api/kv/:ns/:key
    if method == hyper::Method::DELETE {
        let key = rest;
        if key.is_empty() {
            return empty_response(400);
        }
        return match kv_manager.admin_kv_delete(namespace, key) {
            Ok(true) => json_response(200, r#"{"deleted":true}"#),
            Ok(false) => empty_response(404),
            Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
        };
    }

    empty_response(404)
}

/// Per-script route sub-resource: GET returns routes for this script, PUT replaces them.
async fn handle_script_routes(
    method: hyper::Method,
    script_name: &str,
    req: hyper::Request<hyper::body::Incoming>,
    system_db: &SystemDb,
) -> Response<StreamingBody> {
    match method {
        ref m if m == hyper::Method::GET => match system_db.get_routes() {
            Ok(routes) => {
                let filtered: Vec<serde_json::Value> = routes
                    .into_iter()
                    .filter(|r| r.script == script_name)
                    .map(|r| {
                        let mut obj = serde_json::Map::new();
                        if let Some(host) = r.host {
                            obj.insert("host".into(), serde_json::Value::String(host));
                        }
                        if let Some(path) = r.path {
                            obj.insert("path".into(), serde_json::Value::String(path));
                        }
                        serde_json::Value::Object(obj)
                    })
                    .collect();
                json_response(200, &serde_json::to_string(&filtered).unwrap())
            }
            Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
        },
        ref m if m == hyper::Method::PUT => {
            let body = match read_body(req).await {
                Ok(b) => b,
                Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
            };

            // Parse input: array of {host?, path?}
            let new_entries: Vec<serde_json::Value> = match serde_json::from_slice(&body) {
                Ok(v) => v,
                Err(e) => return json_response(400, &format!(r#"{{"error":"{}"}}"#, e)),
            };

            // Convert to RouteEntry, filling in the script field
            let new_routes: Vec<ops::system_db::RouteEntry> = new_entries
                .into_iter()
                .map(|v| ops::system_db::RouteEntry {
                    host: v
                        .get("host")
                        .and_then(|h| h.as_str())
                        .map(|s| s.to_string()),
                    path: v
                        .get("path")
                        .and_then(|p| p.as_str())
                        .map(|s| s.to_string()),
                    script: script_name.to_string(),
                })
                .collect();

            // Read existing, remove old entries for this script, append new ones
            let mut all_routes = match system_db.get_routes() {
                Ok(r) => r,
                Err(e) => return json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            };
            all_routes.retain(|r| r.script != script_name);
            all_routes.extend(new_routes);

            match system_db.set_routes(&all_routes) {
                Ok(()) => json_response(200, r#"{"ok":true}"#),
                Err(e) => json_response(500, &format!(r#"{{"error":"{}"}}"#, e)),
            }
        }
        _ => empty_response(405),
    }
}

/// SSE endpoint: streams script errors filtered by name.
fn handle_script_logs(
    script_name: &str,
    error_tx: &broadcast::Sender<ScriptLogEntry>,
) -> Response<StreamingBody> {
    let mut rx = error_tx.subscribe();
    let name = script_name.to_string();
    let (tx, body_rx) = mpsc::channel::<Bytes>(16);

    tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(entry) => {
                    if entry.script != name {
                        continue;
                    }
                    let ts = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis();
                    let json = format!(
                        r#"{{"script":"{}","message":"{}","ts":{}}}"#,
                        entry.script.replace('\\', "\\\\").replace('"', "\\\""),
                        entry.message.replace('\\', "\\\\").replace('"', "\\\""),
                        ts
                    );
                    let chunk = format!("data: {}\n\n", json);
                    if tx.send(Bytes::from(chunk)).await.is_err() {
                        break; // Client disconnected
                    }
                }
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Response::builder()
        .status(200)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("connection", "keep-alive")
        .body(StreamingBody::new(body_rx))
        .unwrap()
}
