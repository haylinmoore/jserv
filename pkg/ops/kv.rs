use std::cell::RefCell;
use std::collections::HashMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;

use deno_core::{extension, op2, OpState};
use redb::ReadableTable;
use tokio::sync::broadcast;

const KV_TABLE: redb::TableDefinition<&str, &[u8]> = redb::TableDefinition::new("kv");

const TAG_STRING: u8 = 0x00;
const TAG_NUMBER: u8 = 0x01;

fn je(e: impl std::fmt::Display) -> deno_error::JsErrorBox {
    deno_error::JsErrorBox::generic(e.to_string())
}

#[derive(Clone, serde::Serialize)]
pub struct KvChange {
    pub key: String,
    pub value: Option<serde_json::Value>,
}

#[derive(Clone)]
pub struct KvManager {
    data_dir: PathBuf,
    databases: Arc<std::sync::RwLock<HashMap<String, redb::Database>>>,
    pub watchers: Arc<std::sync::RwLock<HashMap<String, broadcast::Sender<KvChange>>>>,
}

fn validate_namespace(ns: &str) -> Result<(), deno_error::JsErrorBox> {
    if ns.is_empty() {
        return Err(deno_error::JsErrorBox::generic(
            "Namespace must not be empty",
        ));
    }
    if !ns
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(deno_error::JsErrorBox::generic(
            "Invalid namespace: must match [a-zA-Z0-9_-]+",
        ));
    }
    Ok(())
}

impl KvManager {
    pub fn new(data_dir: PathBuf) -> Result<Self, anyhow::Error> {
        std::fs::create_dir_all(&data_dir)?;
        Ok(Self {
            data_dir,
            databases: Arc::new(std::sync::RwLock::new(HashMap::new())),
            watchers: Arc::new(std::sync::RwLock::new(HashMap::new())),
        })
    }

    pub fn ensure_namespace(&self, namespace: &str) -> Result<(), deno_error::JsErrorBox> {
        // Check if already exists
        {
            let dbs = self.databases.read().unwrap();
            if dbs.contains_key(namespace) {
                return Ok(());
            }
        }
        // Create
        let path = self.data_dir.join(format!("{}.redb", namespace));
        let db = redb::Database::create(&path).map_err(je)?;
        let (tx, _) = broadcast::channel(64);
        {
            let mut dbs = self.databases.write().unwrap();
            dbs.insert(namespace.to_string(), db);
        }
        {
            let mut watchers = self.watchers.write().unwrap();
            watchers.insert(namespace.to_string(), tx);
        }
        Ok(())
    }

    pub fn list_namespaces(&self) -> Vec<String> {
        let dbs = self.databases.read().unwrap();
        dbs.keys().cloned().collect()
    }

    fn with_db<F, R>(&self, namespace: &str, f: F) -> Result<R, deno_error::JsErrorBox>
    where
        F: FnOnce(&redb::Database) -> Result<R, deno_error::JsErrorBox>,
    {
        {
            let dbs = self.databases.read().unwrap();
            if let Some(db) = dbs.get(namespace) {
                return f(db);
            }
        }
        self.ensure_namespace(namespace)?;
        let dbs = self.databases.read().unwrap();
        let db = dbs.get(namespace).unwrap();
        f(db)
    }

    fn with_watcher<F>(&self, namespace: &str, f: F)
    where
        F: FnOnce(&broadcast::Sender<KvChange>),
    {
        let watchers = self.watchers.read().unwrap();
        if let Some(tx) = watchers.get(namespace) {
            f(tx);
        }
    }

    // Admin API helpers: direct DB access for KV operations

    pub fn admin_kv_get(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<serde_json::Value, anyhow::Error> {
        self.ensure_namespace(namespace)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        let dbs = self.databases.read().unwrap();
        let db = dbs.get(namespace).unwrap();
        let txn = db.begin_read()?;
        let table = match txn.open_table(KV_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(serde_json::Value::Null),
            Err(e) => return Err(e.into()),
        };
        match table.get(key)? {
            Some(guard) => Ok(decode_value(guard.value()).map_err(|e| anyhow::anyhow!("{}", e))?),
            None => Ok(serde_json::Value::Null),
        }
    }

    pub fn admin_kv_set(
        &self,
        namespace: &str,
        key: &str,
        value: &serde_json::Value,
    ) -> Result<(), anyhow::Error> {
        self.ensure_namespace(namespace)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        let encoded = encode_value(value).map_err(|e| anyhow::anyhow!("{}", e))?;
        let dbs = self.databases.read().unwrap();
        let db = dbs.get(namespace).unwrap();
        let txn = db.begin_write()?;
        {
            let mut table = txn.open_table(KV_TABLE)?;
            table.insert(key, encoded.as_slice())?;
        }
        txn.commit()?;
        self.with_watcher(namespace, |tx| {
            let _ = tx.send(KvChange {
                key: key.to_string(),
                value: Some(value.clone()),
            });
        });
        Ok(())
    }

    pub fn admin_kv_delete(&self, namespace: &str, key: &str) -> Result<bool, anyhow::Error> {
        self.ensure_namespace(namespace)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        let dbs = self.databases.read().unwrap();
        let db = dbs.get(namespace).unwrap();
        let txn = db.begin_write()?;
        let existed = {
            let mut table = txn.open_table(KV_TABLE)?;
            let removed = table.remove(key)?;
            removed.is_some()
        };
        txn.commit()?;
        if existed {
            self.with_watcher(namespace, |tx| {
                let _ = tx.send(KvChange {
                    key: key.to_string(),
                    value: None,
                });
            });
        }
        Ok(existed)
    }

    pub fn admin_kv_list(
        &self,
        namespace: &str,
        prefix: &str,
    ) -> Result<Vec<String>, anyhow::Error> {
        self.ensure_namespace(namespace)
            .map_err(|e| anyhow::anyhow!("{}", e))?;
        let dbs = self.databases.read().unwrap();
        let db = dbs.get(namespace).unwrap();
        let txn = db.begin_read()?;
        let table = match txn.open_table(KV_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };

        let mut keys = Vec::new();
        if prefix.is_empty() {
            for result in table.iter()? {
                let (key_guard, _) = result?;
                keys.push(key_guard.value().to_string());
            }
        } else {
            let prefix_dot = format!("{}.", prefix);
            for result in table.range(prefix_dot.as_str()..)? {
                let (key_guard, _) = result?;
                let k = key_guard.value();
                if !k.starts_with(&prefix_dot) {
                    break;
                }
                keys.push(k.to_string());
            }
        }
        Ok(keys)
    }
}

pub struct KvWatchResource {
    pub receiver: RefCell<Option<broadcast::Receiver<KvChange>>>,
    pub prefix: String,
}

impl deno_core::Resource for KvWatchResource {
    fn name(&self) -> std::borrow::Cow<'_, str> {
        "kvWatch".into()
    }
}

fn validate_key(key: &str) -> Result<(), deno_error::JsErrorBox> {
    if key.is_empty() {
        return Err(deno_error::JsErrorBox::generic("Key must not be empty"));
    }
    for seg in key.split('.') {
        if seg.is_empty()
            || !seg
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(deno_error::JsErrorBox::generic(
                "Invalid key: segments must match [a-zA-Z0-9_-]+",
            ));
        }
    }
    Ok(())
}

fn encode_value(value: &serde_json::Value) -> Result<Vec<u8>, deno_error::JsErrorBox> {
    match value {
        serde_json::Value::String(s) => {
            let mut buf = Vec::with_capacity(1 + s.len());
            buf.push(TAG_STRING);
            buf.extend_from_slice(s.as_bytes());
            Ok(buf)
        }
        serde_json::Value::Number(n) => {
            let f = n
                .as_f64()
                .ok_or_else(|| deno_error::JsErrorBox::generic("Number out of f64 range"))?;
            let mut buf = Vec::with_capacity(9);
            buf.push(TAG_NUMBER);
            buf.extend_from_slice(&f.to_be_bytes());
            Ok(buf)
        }
        _ => Err(deno_error::JsErrorBox::generic(
            "KV values must be strings or numbers",
        )),
    }
}

fn decode_value(bytes: &[u8]) -> Result<serde_json::Value, deno_error::JsErrorBox> {
    if bytes.is_empty() {
        return Err(deno_error::JsErrorBox::generic("Empty value"));
    }
    match bytes[0] {
        TAG_STRING => {
            let s = std::str::from_utf8(&bytes[1..]).map_err(je)?;
            Ok(serde_json::Value::String(s.to_string()))
        }
        TAG_NUMBER => {
            if bytes.len() != 9 {
                return Err(deno_error::JsErrorBox::generic("Invalid number encoding"));
            }
            let n = f64::from_be_bytes(bytes[1..9].try_into().unwrap());
            Ok(serde_json::json!(n))
        }
        tag => Err(deno_error::JsErrorBox::generic(format!(
            "Unknown value tag: {}",
            tag
        ))),
    }
}

#[op2]
#[serde]
pub fn op_kv_get(
    state: &mut OpState,
    #[string] namespace: &str,
    #[string] key: &str,
) -> Result<serde_json::Value, deno_error::JsErrorBox> {
    validate_key(key)?;
    validate_namespace(namespace)?;
    let manager = state.borrow::<KvManager>();
    manager.with_db(namespace, |db| {
        let txn = db.begin_read().map_err(je)?;
        let table = match txn.open_table(KV_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(serde_json::Value::Null),
            Err(e) => return Err(je(e)),
        };
        match table.get(key).map_err(je)? {
            Some(guard) => decode_value(guard.value()),
            None => Ok(serde_json::Value::Null),
        }
    })
}

#[op2]
pub fn op_kv_set(
    state: &mut OpState,
    #[string] namespace: &str,
    #[string] key: &str,
    #[serde] value: serde_json::Value,
) -> Result<(), deno_error::JsErrorBox> {
    validate_key(key)?;
    validate_namespace(namespace)?;
    let encoded = encode_value(&value)?;
    let manager = state.borrow::<KvManager>();
    manager.with_db(namespace, |db| {
        let txn = db.begin_write().map_err(je)?;
        {
            let mut table = txn.open_table(KV_TABLE).map_err(je)?;
            table.insert(key, encoded.as_slice()).map_err(je)?;
        }
        txn.commit().map_err(je)?;
        Ok(())
    })?;
    // Broadcast change to watchers
    let manager = state.borrow::<KvManager>();
    manager.with_watcher(namespace, |tx| {
        let _ = tx.send(KvChange {
            key: key.to_string(),
            value: Some(value),
        });
    });
    Ok(())
}

#[op2(fast)]
pub fn op_kv_delete(
    state: &mut OpState,
    #[string] namespace: &str,
    #[string] key: &str,
) -> Result<bool, deno_error::JsErrorBox> {
    validate_key(key)?;
    validate_namespace(namespace)?;
    let manager = state.borrow::<KvManager>();
    let existed = manager.with_db(namespace, |db| {
        let txn = db.begin_write().map_err(je)?;
        let existed = {
            let mut table = txn.open_table(KV_TABLE).map_err(je)?;
            let removed = table.remove(key).map_err(je)?;
            removed.is_some()
        };
        txn.commit().map_err(je)?;
        Ok(existed)
    })?;
    // Broadcast deletion to watchers
    if existed {
        let manager = state.borrow::<KvManager>();
        manager.with_watcher(namespace, |tx| {
            let _ = tx.send(KvChange {
                key: key.to_string(),
                value: None,
            });
        });
    }
    Ok(existed)
}

#[op2]
#[serde]
pub fn op_kv_list(
    state: &mut OpState,
    #[string] namespace: &str,
    #[string] prefix: &str,
) -> Result<Vec<String>, deno_error::JsErrorBox> {
    if !prefix.is_empty() {
        validate_key(prefix)?;
    }
    validate_namespace(namespace)?;
    let manager = state.borrow::<KvManager>();
    manager.with_db(namespace, |db| {
        let txn = db.begin_read().map_err(je)?;
        let table = match txn.open_table(KV_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(je(e)),
        };

        let mut keys = Vec::new();
        if prefix.is_empty() {
            for result in table.iter().map_err(je)? {
                let (key_guard, _) = result.map_err(je)?;
                keys.push(key_guard.value().to_string());
            }
        } else {
            let prefix_dot = format!("{}.", prefix);
            for result in table.range(prefix_dot.as_str()..).map_err(je)? {
                let (key_guard, _) = result.map_err(je)?;
                let k = key_guard.value();
                if !k.starts_with(&prefix_dot) {
                    break;
                }
                keys.push(k.to_string());
            }
        }

        Ok(keys)
    })
}

#[op2(fast)]
#[smi]
pub fn op_kv_watch(
    state: &mut OpState,
    #[string] namespace: &str,
    #[string] prefix: &str,
) -> Result<u32, deno_error::JsErrorBox> {
    validate_namespace(namespace)?;
    let receiver = {
        let manager = state.borrow::<KvManager>();
        manager.ensure_namespace(namespace)?;
        let watchers = manager.watchers.read().unwrap();
        let tx = watchers.get(namespace).ok_or_else(|| {
            deno_error::JsErrorBox::generic(format!("Unknown namespace: {}", namespace))
        })?;
        tx.subscribe()
    };
    let resource = KvWatchResource {
        receiver: RefCell::new(Some(receiver)),
        prefix: prefix.to_string(),
    };
    let rid = state.resource_table.add(resource);
    Ok(rid)
}

#[op2]
#[serde]
pub async fn op_kv_watch_next(
    state: Rc<RefCell<OpState>>,
    #[smi] rid: u32,
) -> Result<Option<KvChange>, deno_error::JsErrorBox> {
    let resource = {
        let state = state.borrow();
        state
            .resource_table
            .get::<KvWatchResource>(rid)
            .map_err(|e| deno_error::JsErrorBox::generic(e.to_string()))?
    };

    let mut receiver = resource
        .receiver
        .borrow_mut()
        .take()
        .ok_or_else(|| deno_error::JsErrorBox::generic("kv watch receiver already taken"))?;
    let prefix = resource.prefix.clone();

    loop {
        match receiver.recv().await {
            Ok(change) => {
                if prefix.is_empty() || change.key.starts_with(&prefix) {
                    *resource.receiver.borrow_mut() = Some(receiver);
                    return Ok(Some(change));
                }
                // Skip non-matching prefix, keep looping
            }
            Err(broadcast::error::RecvError::Closed) => {
                // Channel closed
                drop(receiver);
                drop(resource);
                let mut state = state.borrow_mut();
                let _ = state.resource_table.take_any(rid);
                return Ok(None);
            }
            Err(broadcast::error::RecvError::Lagged(_)) => {
                // Missed some messages, continue
            }
        }
    }
}

#[op2(fast)]
pub fn op_kv_watch_close(state: &mut OpState, #[smi] rid: u32) {
    let _ = state.resource_table.take_any(rid);
}

extension!(
    kv,
    ops = [
        op_kv_get,
        op_kv_set,
        op_kv_delete,
        op_kv_list,
        op_kv_watch,
        op_kv_watch_next,
        op_kv_watch_close
    ],
);
