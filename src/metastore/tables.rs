use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;

use arc_swap::ArcSwap;
use uuid::Uuid;

use crate::errors::{DatabaseError, Result};
use crate::fileutils::ProtoFile;
use crate::{errors, pdb_proto};

pub const TABLE_REGISTRY_FILE: &str = "tableregistry.pb";

#[derive(Debug, Clone)]
pub struct Table {
    meta: pdb_proto::TableMeta,
    id: Uuid,
}

impl Table {
    pub fn id(&self) -> Uuid {
        self.id
    }

    pub fn name(&self) -> &str {
        &self.meta.name
    }

    pub fn columns(&self) -> &[pdb_proto::Column] {
        &self.meta.columns
    }

    pub fn validate(&self) -> errors::Result<()> {
        if self.name().trim().is_empty() {
            return Err(DatabaseError::InvalidTableSchema {
                reason: "table name cannot be empty".into(),
            });
        }
        if self.columns().is_empty() {
            return Err(DatabaseError::InvalidTableSchema {
                reason: "table must have at least one column".into(),
            });
        }

        let mut seen = HashSet::with_capacity(self.columns().len());
        for col in self.columns() {
            if col.name.trim().is_empty() {
                return Err(DatabaseError::InvalidTableSchema {
                    reason: "column name cannot be empty".into(),
                });
            }
            if !seen.insert(col.name.as_str()) {
                return Err(DatabaseError::InvalidTableSchema {
                    reason: format!("duplicate column name '{}'", col.name),
                });
            }
            if col.r#type() == pdb_proto::column::Type::Unspecified {
                return Err(DatabaseError::InvalidTableSchema {
                    reason: format!(
                        "invalid column type for column '{}'",
                        col.name
                    ),
                });
            }
        }

        Ok(())
    }
}

impl TryFrom<pdb_proto::TableMeta> for Table {
    type Error = DatabaseError;

    fn try_from(meta: pdb_proto::TableMeta) -> errors::Result<Self> {
        let id = Uuid::from_slice(&meta.id)?;
        Ok(Self { meta, id })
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

pub struct TableRegistry {
    // TODO: decide between arcswap and rwlock.
    state: ArcSwap<RegistryState>,
    write_lock: Mutex<ProtoFile<pdb_proto::TableRegistry>>,
}

impl TableRegistry {
    pub async fn new(base_dir: &Path) -> errors::Result<Self> {
        Ok(Self {
            state: ArcSwap::from_pointee(RegistryState::new()),
            write_lock: Mutex::new(
                ProtoFile::new(&base_dir.join(TABLE_REGISTRY_FILE)).await?,
            ),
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
            state.insert(Arc::new(Table::try_from(table_meta)?))?;
        }

        self.state.store(Arc::new(state));
        Ok(())
    }

    pub fn get_table_by_name(&self, name: &str) -> Option<TableReference> {
        self.state.load().by_name.get(name).cloned()
    }

    pub fn get_table_by_id(&self, id: &Uuid) -> Option<TableReference> {
        self.state.load().by_id.get(id).cloned()
    }

    pub async fn create_table(
        &mut self,
        table: Table,
    ) -> Result<TableReference> {
        table.validate()?;

        let file = self.write_lock.lock().await;
        let state = self.state.load_full();

        let table = Arc::new(table);
        let mut new_state = (*state).clone();

        new_state.insert(table.clone())?;

        file.write(&new_state.to_proto()).await?;
        self.state.swap(Arc::new(new_state));

        Ok(table)
    }

    pub async fn delete_table(
        &mut self,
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
