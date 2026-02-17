use std::path::Path;
use std::sync::Arc;

use redb::ReadableTable;
use serde::{Deserialize, Serialize};

const SCRIPTS_TABLE: redb::TableDefinition<&str, &str> = redb::TableDefinition::new("scripts");
const ROUTES_TABLE: redb::TableDefinition<&str, &str> = redb::TableDefinition::new("routes");

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct RouteEntry {
    pub host: Option<String>,
    pub path: Option<String>,
    pub script: String,
}

pub struct SystemDb {
    db: redb::Database,
}

impl SystemDb {
    pub fn open(path: &Path) -> Result<Self, anyhow::Error> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let db = redb::Database::create(path)?;
        Ok(Self { db })
    }

    pub fn get_script(&self, name: &str) -> Result<Option<String>, anyhow::Error> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(SCRIPTS_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match table.get(name)? {
            Some(guard) => Ok(Some(guard.value().to_string())),
            None => Ok(None),
        }
    }

    pub fn set_script(&self, name: &str, code: &str) -> Result<(), anyhow::Error> {
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(SCRIPTS_TABLE)?;
            table.insert(name, code)?;
        }
        txn.commit()?;
        Ok(())
    }

    pub fn delete_script(&self, name: &str) -> Result<bool, anyhow::Error> {
        let txn = self.db.begin_write()?;
        let existed = {
            let mut table = txn.open_table(SCRIPTS_TABLE)?;
            let removed = table.remove(name)?;
            removed.is_some()
        };
        txn.commit()?;
        Ok(existed)
    }

    pub fn list_scripts(&self) -> Result<Vec<String>, anyhow::Error> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(SCRIPTS_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let mut names = Vec::new();
        for result in table.iter()? {
            let (key, _) = result?;
            names.push(key.value().to_string());
        }
        Ok(names)
    }

    pub fn get_routes(&self) -> Result<Vec<RouteEntry>, anyhow::Error> {
        let txn = self.db.begin_read()?;
        let table = match txn.open_table(ROUTES_TABLE) {
            Ok(t) => t,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        match table.get("config")? {
            Some(guard) => {
                let routes: Vec<RouteEntry> = serde_json::from_str(guard.value())?;
                Ok(routes)
            }
            None => Ok(Vec::new()),
        }
    }

    pub fn set_routes(&self, routes: &[RouteEntry]) -> Result<(), anyhow::Error> {
        let json = serde_json::to_string(routes)?;
        let txn = self.db.begin_write()?;
        {
            let mut table = txn.open_table(ROUTES_TABLE)?;
            table.insert("config", json.as_str())?;
        }
        txn.commit()?;
        Ok(())
    }
}

// Allow sharing across threads
unsafe impl Send for SystemDb {}
unsafe impl Sync for SystemDb {}

pub type SharedSystemDb = Arc<SystemDb>;
