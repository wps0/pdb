use crate::errors;
pub use crate::tables::{
    Table, TableReference, TableRegistry, TableRegistryConfig,
};

pub struct Metastore {
    pub tables: TableRegistry,
}

impl Metastore {
    pub async fn new(
        table_config: TableRegistryConfig,
    ) -> errors::Result<Self> {
        let tables = TableRegistry::new(table_config).await?;
        tables.load().await?;
        Ok(Self { tables })
    }
}
