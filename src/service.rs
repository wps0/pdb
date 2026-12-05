use std::path::Path;
use std::time::Instant;

use crate::{errors, metastore, pdb_proto};

pub struct Database {
    pub metastore: metastore::Metastore,
    pub started_at: Instant,
}

impl Database {
    pub async fn new(data_dir: &Path) -> errors::Result<Self> {
        Ok(Self {
            metastore: metastore::Metastore::new(data_dir).await?,
            started_at: Instant::now(),
        })
    }

    pub async fn create_table(
        &self,
        name: String,
        columns: Vec<pdb_proto::Column>,
    ) -> errors::Result<metastore::TableReference> {
        self.metastore
            .tables
            .create_table(metastore::Table::new(name, columns)?)
            .await
    }
}
