use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use crate::{errors, metastore, pdb_proto, queries, tables};

pub struct Database {
    pub metastore: Arc<metastore::Metastore>,
    pub planner: queries::QueryPlanner,
    pub executor: queries::QueryExecutor,
    pub started_at: Instant,
}

impl Database {
    pub async fn new(data_dir: &Path) -> errors::Result<Self> {
        let metastore = Arc::new(
            metastore::Metastore::new(tables::TableRegistryConfig::new(
                data_dir,
            ))
            .await?,
        );
        Ok(Self {
            metastore: metastore.clone(),
            planner: queries::QueryPlanner::new(metastore),
            executor: queries::QueryExecutor {},
            started_at: Instant::now(),
        })
    }

    pub async fn create_table(
        &self,
        name: String,
        columns: Vec<pdb_proto::Column>,
    ) -> errors::Result<metastore::TableReference> {
        self.metastore.tables.create_table(name, columns).await
    }

    // TODO: maybe make get_table_by_id return the result
    pub fn get_table_by_id(
        &self,
        id: uuid::Uuid,
    ) -> errors::Result<metastore::TableReference> {
        self.metastore.tables.get_table_by_id(&id)
    }

    pub async fn delete_table(
        &self,
        table: metastore::TableReference,
    ) -> errors::Result<()> {
        self.metastore.tables.delete_table(table).await
    }
}
