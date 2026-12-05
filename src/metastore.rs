mod tables;

use crate::errors;

use std::path::Path;

pub use tables::{Table, TableReference, TableRegistry};

pub struct Metastore {
    pub tables: TableRegistry,
}

impl Metastore {
    pub async fn new(base_dir: &Path) -> errors::Result<Self> {
        let tables = TableRegistry::new(base_dir).await?;
        tables.load().await?;
        Ok(Self { tables })
    }
}
