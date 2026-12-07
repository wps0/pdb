use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arc_swap::ArcSwap;
use tokio::fs::File;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::errors::{DatabaseError, Result};
use crate::fileutils::ProtoFile;
use crate::{errors, pdb_proto, storage};

pub(crate) const TABLE_REGISTRY_FILE: &str = "tableregistry.pb";
pub(crate) const TABLES_DIR: &str = "table";
pub(crate) const TABLE_DATA_DIR: &str = "data";
pub(crate) const TMP_DIR: &str = "tmp";
pub(crate) const DATA_FILE_EXTENSION: &str = "isdb";

#[derive(Debug)]
pub struct Table {
    meta: pdb_proto::TableMeta,
    id: Uuid,
    base_dir: PathBuf,
    data_dir: PathBuf,
    tmp_dir: PathBuf,
    data_dir_file: File,
    data_files: ArcSwap<Vec<PathBuf>>,
    deleted: AtomicBool,
}

impl Table {
    pub async fn new(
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
        let tmp_dir = registry_base_dir.join(TMP_DIR);

        tokio::fs::create_dir_all(&tmp_dir).await?;
        tokio::fs::create_dir_all(&data_dir).await?;
        let data_dir_file = File::open(&data_dir).await?;

        Ok(Self {
            meta: pdb_proto::TableMeta {
                id: id.as_bytes().to_vec(),
                name,
                columns,
            },
            id,
            base_dir,
            data_dir,
            tmp_dir,
            data_dir_file,
            data_files: ArcSwap::from_pointee(Vec::new()),
            deleted: AtomicBool::new(false),
        })
    }

    async fn from_proto(
        meta: pdb_proto::TableMeta,
        registry_base_dir: &Path,
    ) -> errors::Result<Self> {
        let id = Uuid::from_slice(&meta.id)?;
        let base_dir = registry_base_dir.join(TABLES_DIR).join(id.to_string());
        let data_dir = base_dir.join(TABLE_DATA_DIR);
        let tmp_dir = registry_base_dir.join(TMP_DIR);
        let files = Self::load_data_files(&data_dir).await?;
        tokio::fs::create_dir_all(&tmp_dir).await?;
        tokio::fs::create_dir_all(&data_dir).await?;
        let data_dir_file = File::open(&data_dir).await?;

        Ok(Self {
            meta,
            id,
            base_dir,
            data_dir,
            tmp_dir,
            data_dir_file,
            data_files: ArcSwap::from_pointee(files),
            deleted: AtomicBool::new(false),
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

    pub fn storage_schema(&self) -> errors::Result<Vec<storage::ColumnSchema>> {
        let mut schema = Vec::with_capacity(self.meta.columns.len());
        for col in &self.meta.columns {
            schema.push(storage::ColumnSchema::new(
                storage::ColumnType::try_from(col.r#type())?,
            ));
        }
        Ok(schema)
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn tmp_dir(&self) -> &Path {
        &self.tmp_dir
    }

    // Get the snapshot of committed data files.
    pub fn get_data_files(&self) -> Vec<PathBuf> {
        self.data_files.load().as_ref().clone()
    }

    pub async fn add_data_file(
        &self,
        src_path: &Path,
    ) -> errors::Result<PathBuf> {
        let tmp_file = tokio::fs::File::open(src_path).await?;
        tmp_file.sync_data().await?;
        drop(tmp_file);

        let dest_path = self
            .data_dir
            .join(format!("{}.{DATA_FILE_EXTENSION}", Uuid::new_v4()));

        tokio::fs::rename(src_path, &dest_path).await?;
        self.data_dir_file.sync_data().await?;

        self.data_files.rcu(|current| {
            let mut next = (**current).clone();
            next.push(dest_path.clone());
            next
        });

        Ok(dest_path)
    }

    // Create an empty data file in db-root/tmp.
    pub async fn make_temp_data_file(&self) -> errors::Result<PathBuf> {
        let path = self
            .tmp_dir
            .join(format!("{}.{DATA_FILE_EXTENSION}", Uuid::new_v4()));
        tokio::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await?;
        Ok(path)
    }

    async fn load_data_files(data_dir: &Path) -> errors::Result<Vec<PathBuf>> {
        let mut entries = match tokio::fs::read_dir(data_dir).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Ok(vec![]);
            }
            Err(e) => return Err(e.into()),
        };

        let mut files = vec![];
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            if !entry.file_type().await?.is_file() {
                continue;
            }
            if path.extension().is_some()
                && path.extension().unwrap() != DATA_FILE_EXTENSION
            {
                continue;
            }
            files.push(path);
        }
        Ok(files)
    }
}

impl Drop for Table {
    fn drop(&mut self) {
        if self.deleted.load(Ordering::Acquire) {
            std::fs::remove_dir_all(&self.base_dir).ok();
        }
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
    tmp_dir: PathBuf,
}

impl TableRegistryConfig {
    pub fn new(base_dir: impl Into<PathBuf>) -> Self {
        let base_dir = base_dir.into();
        let tmp_dir = base_dir.join(TMP_DIR);
        Self { base_dir, tmp_dir }
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn tmp_dir(&self) -> &Path {
        &self.tmp_dir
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
        tokio::fs::create_dir_all(config.tmp_dir()).await?;
        Ok(Self {
            config,
            state: ArcSwap::from_pointee(RegistryState::new()),
            write_lock: Mutex::new(ProtoFile::new(&registry_path).await?),
        })
    }

    pub async fn load(&self) -> errors::Result<()> {
        let file = self.write_lock.lock().await;

        tokio::fs::remove_dir_all(self.config.tmp_dir()).await?;
        tokio::fs::create_dir_all(self.config.tmp_dir()).await?;

        let registry = match file.read().await {
            Ok(registry) => registry,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                pdb_proto::TableRegistry::default()
            }
            Err(e) => return Err(e.into()),
        };

        let mut state = RegistryState::new();
        for table_meta in registry.tables {
            let table =
                Table::from_proto(table_meta, self.config.base_dir()).await?;
            state.insert(Arc::new(table))?;
        }

        self.state.store(Arc::new(state));
        Ok(())
    }

    pub fn list_tables(&self) -> Vec<TableReference> {
        self.state.load().by_id.values().cloned().collect()
    }

    pub fn get_table_by_name(
        &self,
        name: &str,
    ) -> errors::Result<TableReference> {
        match self.state.load().by_name.get(name).cloned() {
            Some(table) => Ok(table),
            None => Err(errors::DatabaseError::TableNotFound {
                name: name.to_owned(),
            }),
        }
    }

    pub fn get_table_by_id(&self, id: &Uuid) -> errors::Result<TableReference> {
        match self.state.load().by_id.get(id).cloned() {
            Some(table) => Ok(table),
            None => Err(errors::DatabaseError::TableNotFound {
                name: id.to_string(),
            }),
        }
    }

    pub async fn create_table(
        &self,
        name: String,
        columns: Vec<pdb_proto::Column>,
    ) -> Result<TableReference> {
        let table = Table::new(name, columns, self.config.base_dir()).await?;
        let file = self.write_lock.lock().await;
        let state = self.state.load_full();

        let table = Arc::new(table);
        let mut new_state = (*state).clone();

        if let Err(err) = new_state.insert(table.clone()) {
            table.deleted.store(true, Ordering::Release);
            return Err(err);
        }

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
        table.deleted.store(true, Ordering::Release);

        Ok(())
    }
}
