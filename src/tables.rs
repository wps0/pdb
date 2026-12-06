use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;

use arc_swap::ArcSwap;
use uuid::Uuid;

use crate::errors::{DatabaseError, Result};
use crate::fileutils::ProtoFile;
use crate::{errors, pdb_proto};

pub(crate) const TABLE_REGISTRY_FILE: &str = "tableregistry.pb";
pub(crate) const FILE_REGISTRY: &str = "fileregistry.pb";
pub(crate) const TABLES_DIR: &str = "table";
pub(crate) const TABLE_DATA_DIR: &str = "data";

#[derive(Debug, Clone)]
pub struct Table {
    meta: pdb_proto::TableMeta,
    id: Uuid,
    base_dir: PathBuf,
    data_dir: PathBuf,
}

impl Table {
    pub fn new(
        name: String,
        columns: Vec<pdb_proto::Column>,
        registry_base_dir: &Path,
    ) -> errors::Result<Self> {
        if name.trim().is_empty() || columns.is_empty() {
            return Err(DatabaseError::InvalidTableSchema {
                reason: "table name and columns must not be empty".into(),
            });
        }

        let mut seen = HashSet::with_capacity(columns.len());
        for col in &columns {
            if col.name.trim().is_empty() || !seen.insert(col.name.as_str()) {
                return Err(DatabaseError::InvalidTableSchema {
                    reason: format!(
                        "invalid or duplicate column '{}'",
                        col.name
                    ),
                });
            }
        }

        let id = Uuid::new_v4();
        let base_dir = registry_base_dir.join(TABLES_DIR).join(id.to_string());
        let data_dir = base_dir.join(TABLE_DATA_DIR);
        Ok(Self {
            meta: pdb_proto::TableMeta {
                id: id.as_bytes().to_vec(),
                name,
                columns,
            },
            id,
            base_dir,
            data_dir,
        })
    }

    fn from_proto(
        meta: pdb_proto::TableMeta,
        registry_base_dir: &Path,
    ) -> errors::Result<Self> {
        let id = Uuid::from_slice(&meta.id)?;
        let base_dir = registry_base_dir.join(TABLES_DIR).join(id.to_string());
        let data_dir = base_dir.join(TABLE_DATA_DIR);
        Ok(Self {
            meta,
            id,
            base_dir,
            data_dir,
        })
    }

    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.meta.name
    }

    pub fn columns(&self) -> &[pdb_proto::Column] {
        &self.meta.columns
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn file_registry_path(&self) -> PathBuf {
        self.base_dir.join(FILE_REGISTRY)
    }
}

pub type TableReference = Arc<Table>;

#[derive(Debug, Clone)]
struct RegistryState {
    by_name: HashMap<String, Arc<Table>>,
    by_id: HashMap<Uuid, Arc<Table>>,
}

impl RegistryState {
    fn new() -> Self {
        Self {
            by_name: HashMap::new(),
            by_id: HashMap::new(),
        }
    }

    fn insert(&mut self, table: Arc<Table>) -> Result<TableReference> {
        if self.by_name.contains_key(table.name())
            || self.by_id.contains_key(&table.id())
        {
            return Err(DatabaseError::TableAlreadyExists {
                name: table.name().to_owned(),
            });
        }
        self.by_name.insert(table.name().to_owned(), table.clone());
        self.by_id.insert(table.id(), table.clone());
        Ok(table)
    }

    fn to_proto(&self) -> pdb_proto::TableRegistry {
        pdb_proto::TableRegistry {
            tables: self.by_id.values().map(|t| t.meta.clone()).collect(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TableRegistryConfig {
    base_dir: PathBuf,
}

impl TableRegistryConfig {
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        Self {
            base_dir: base_dir.into(),
        }
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }
}

pub struct TableRegistry {
    config: TableRegistryConfig,
    // TODO: decide between arcswap and rwlock.
    state: ArcSwap<RegistryState>,
    write_lock: Mutex<ProtoFile<pdb_proto::TableRegistry>>,
}

impl TableRegistry {
    pub async fn new(config: TableRegistryConfig) -> errors::Result<Self> {
        let registry_path = config.base_dir().join(TABLE_REGISTRY_FILE);
        Ok(Self {
            config,
            state: ArcSwap::from_pointee(RegistryState::new()),
            write_lock: Mutex::new(ProtoFile::new(&registry_path).await?),
        })
    }

    pub async fn load(&self) -> errors::Result<()> {
        let file = self.write_lock.lock().await;

        let registry = match file.read().await {
            Ok(registry) => registry,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                pdb_proto::TableRegistry::default()
            }
            Err(e) => return Err(e.into()),
        };

        let mut state = RegistryState::new();
        for table_meta in registry.tables {
            state.insert(Arc::new(Table::from_proto(
                table_meta,
                self.config.base_dir(),
            )?))?;
        }

        self.state.store(Arc::new(state));
        Ok(())
    }

    pub fn list_tables(&self) -> Vec<TableReference> {
        self.state.load().by_id.values().cloned().collect()
    }

    pub fn get_table_by_name(&self, name: &str) -> Option<TableReference> {
        self.state.load().by_name.get(name).cloned()
    }

    pub fn get_table_by_id(&self, id: &Uuid) -> Option<TableReference> {
        self.state.load().by_id.get(id).cloned()
    }

    pub async fn create_table(
        &self,
        name: String,
        columns: Vec<pdb_proto::Column>,
    ) -> Result<TableReference> {
        let table = Table::new(name, columns, self.config.base_dir())?;
        let file = self.write_lock.lock().await;
        let state = self.state.load_full();

        let table = Arc::new(table);
        let mut new_state = (*state).clone();

        new_state.insert(table.clone())?;

        file.write(&new_state.to_proto()).await?;
        self.state.store(Arc::new(new_state));

        Ok(table)
    }

    pub async fn delete_table(
        &self,
        table: TableReference,
    ) -> errors::Result<()> {
        let file = self.write_lock.lock().await;
        let state = self.state.load_full();

        if !state.by_id.contains_key(&table.id()) {
            return Err(DatabaseError::TableNotFound {
                name: table.name().to_owned(),
            });
        }

        let mut new_state = (*state).clone();
        new_state.by_id.remove(&table.id());
        new_state.by_name.remove(table.name());
        file.write(&new_state.to_proto()).await?;
        self.state.store(Arc::new(new_state));

        Ok(())
    }
}
