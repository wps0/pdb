use std::path::Path;
use std::time::Instant;

use crate::{errors, metastore, pdb_proto, queries, tables};

pub struct Database {
    pub metastore: metastore::Metastore,
    pub planner: queries::QueryPlanner,
    pub executor: queries::QueryExecutor,
    pub started_at: Instant,
}

impl Database {
    pub async fn new(data_dir: &Path) -> errors::Result<Self> {
        Ok(Self {
            metastore: metastore::Metastore::new(
                tables::TableRegistryConfig::new(data_dir),
            )
            .await?,
            planner: queries::QueryPlanner {},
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
        match self.metastore.tables.get_table_by_id(&id) {
            Some(table) => Ok(table),
            None => Err(errors::DatabaseError::TableNotFound {
                name: id.to_string(),
            }),
        }
    }

    pub async fn delete_table(
        &self,
        table: metastore::TableReference,
    ) -> errors::Result<()> {
        self.metastore.tables.delete_table(table).await
    }
}
