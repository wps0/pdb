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
        &mut self,
        name: String,
        columns: Vec<pdb_proto::Column>,
    ) -> errors::Result<metastore::TableReference> {
        self.metastore
            .tables
            .create_table(metastore::Table::try_from(pdb_proto::TableMeta {
                id: uuid::Uuid::new_v4().as_bytes().to_vec(),
                name,
                columns,
            })?)
            .await
    }
}
