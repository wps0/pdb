use crate::errors;
pub use crate::tables::{Table, TableReference, TableRegistry};

use std::path::Path;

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
