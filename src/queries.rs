use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::{errors, metastore, sql, storage, tables};
use sql::QueryDefinition;

pub struct ExecutionContext {
    pub tmp_dir: PathBuf,
    pub result_files: Vec<PathBuf>,
    pub result_schema: Vec<storage::ColumnSchema>,
}

impl ExecutionContext {
    pub fn new(tmp_dir: PathBuf) -> Self {
        ExecutionContext {
            tmp_dir,
            result_files: Vec::new(),
            result_schema: Vec::new(),
        }
    }
}

pub struct QueryPlan {
    plan: Vec<QueryPlanNode>,
}

struct FullScan {
    table: tables::TableReference,
    files: Vec<PathBuf>,
}

impl FullScan {
    async fn execute(self, ctx: &mut ExecutionContext) -> errors::Result<()> {
        ctx.result_schema = self.table.storage_schema()?;
        for src in &self.files {
            let target =
                ctx.tmp_dir.join(format!("{}.isdb", uuid::Uuid::new_v4()));
            if tokio::fs::hard_link(src, &target).await.is_err() {
                tokio::fs::copy(src, &target).await?;
            }
            ctx.result_files.push(target);
        }
        Ok(())
    }
}

// Copies a fragment of a CSV file to a new ISDB file.
struct CsvCopy {
    table: tables::TableReference,
    src_csv: PathBuf,
    dst_isdb: PathBuf,
    rows_from: usize,
    has_header: bool,
    rows_to: Option<usize>,
    // table column idx -> CSV column idx.
    column_mapping: Vec<usize>,
}

impl CsvCopy {
    async fn execute(self, _: &mut ExecutionContext) -> errors::Result<()> {
        tokio::task::spawn_blocking(move || {
            let res = self.copy_sync();
            if res.is_err() {
                std::fs::remove_file(&self.dst_isdb);
            }
            res
        })
        .await
        .map_err(std::io::Error::other)?
    }

    fn copy_sync(&self) -> errors::Result<()> {
        let schema = self.table.storage_schema()?;
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(self.has_header)
            .from_path(&self.src_csv)?;
        let mut writer =
            storage::DataFileWriter::from_path(&self.dst_isdb, schema.clone())?;

        let end_row: usize = self.rows_to.unwrap_or(usize::MAX);
        let mut record = csv::StringRecord::new();
        for row_idx in 0..end_row {
            if !reader.read_record(&mut record)? {
                break;
            }
            if row_idx < self.rows_from {
                continue;
            }
            writer.append_row(self.decode_row(&record, &schema)?)?;
        }

        writer.flush()?;
        Ok(())
    }

    fn decode_row(
        &self,
        record: &csv::StringRecord,
        schema: &Vec<storage::ColumnSchema>,
    ) -> errors::Result<Vec<storage::Value>> {
        let mut row = Vec::with_capacity(schema.len());
        for col_idx in 0..schema.len() {
            let csv_idx = self.column_mapping[col_idx];
            if csv_idx >= record.len() {
                return Err(errors::DatabaseError::InvalidData {
                    reason: format!(
                        "CSV row has {} columns, needed index {csv_idx}",
                        record.len()
                    ),
                });
            }
            row.push(Self::parse_csv_cell(
                &record[csv_idx],
                schema[col_idx].ctype(),
            )?);
        }
        Ok(row)
    }

    fn parse_csv_cell(
        cell: &str,
        ctype: storage::ColumnType,
    ) -> errors::Result<storage::Value> {
        Ok(match ctype {
            storage::ColumnType::VarChar => storage::Value::from(cell),
            storage::ColumnType::Int64 => {
                storage::Value::from(cell.trim().parse::<i64>()?)
            }
            storage::ColumnType::Bool => storage::Value::from(
                cell.trim().to_ascii_lowercase().parse::<bool>()?,
            ),
        })
    }
}

// Makes the rows in the files visible for other queries atomically.
struct CommitFiles {
    table: tables::TableReference,
    path: PathBuf,
}

impl CommitFiles {
    async fn execute(self, _: &mut ExecutionContext) -> errors::Result<()> {
        self.table.add_data_file(&self.path).await?;
        Ok(())
    }
}

enum QueryPlanNode {
    FullScan(FullScan),
    CsvCopy(CsvCopy),
    CommitFiles(CommitFiles),
}

impl QueryPlanNode {
    async fn execute(self, ctx: &mut ExecutionContext) -> errors::Result<()> {
        match self {
            Self::FullScan(node) => node.execute(ctx).await,
            Self::CsvCopy(node) => node.execute(ctx).await,
            Self::CommitFiles(node) => node.execute(ctx).await,
        }
    }
}

pub struct QueryPlanner {
    metastore: Arc<metastore::Metastore>,
}

impl QueryPlanner {
    pub fn new(metastore: Arc<metastore::Metastore>) -> QueryPlanner {
        QueryPlanner { metastore }
    }

    pub async fn plan(
        &self,
        query: &QueryDefinition,
    ) -> errors::Result<QueryPlan> {
        match query {
            QueryDefinition::Copy(q) => self.plan_copy_query(q).await,
            QueryDefinition::Select(q) => self.plan_select_query(q),
        }
    }

    fn build_column_mapping(
        table: &tables::TableReference,
        destination_columns: &Vec<String>,
    ) -> errors::Result<Vec<usize>> {
        let cols = table.columns();
        if destination_columns.is_empty() {
            return Ok((0..cols.len()).collect());
        }

        let mut csv_idx_by_name =
            HashMap::with_capacity(destination_columns.len());
        for csv_idx in 0..destination_columns.len() {
            let name = destination_columns[csv_idx].as_str();
            if name.is_empty() {
                continue;
            }
            if csv_idx_by_name.insert(name, csv_idx).is_some() {
                return Err(errors::DatabaseError::InvalidData {
                    reason: format!(
                        "duplicate column '{name}' for table '{}'",
                        table.name()
                    ),
                });
            }
        }

        let mut mapping = Vec::with_capacity(cols.len());
        for col in cols {
            let idx = csv_idx_by_name.get(col.name.as_str());
            if idx.is_none() {
                return Err(errors::DatabaseError::InvalidData {
                    reason: format!(
                        "missing column '{}' for table '{}'",
                        col.name,
                        table.name()
                    ),
                });
            }
            mapping.push(*idx.unwrap());
        }

        Ok(mapping)
    }

    async fn plan_copy_query(
        &self,
        q: &sql::CopyQuery,
    ) -> errors::Result<QueryPlan> {
        let dst = self
            .metastore
            .tables
            .get_table_by_name(&q.destination_table_name)?;
        let dst_isdb = dst.make_temp_data_file().await?;

        Ok(QueryPlan {
            plan: vec![
                QueryPlanNode::CsvCopy(CsvCopy {
                    table: dst.clone(),
                    src_csv: PathBuf::from(&q.source_filepath),
                    dst_isdb: dst_isdb.clone(),
                    rows_from: 0,
                    has_header: q.does_csv_contain_header,
                    rows_to: None,
                    column_mapping: Self::build_column_mapping(
                        &dst,
                        q.destination_columns.as_ref().unwrap_or(&Vec::new()),
                    )?,
                }),
                QueryPlanNode::CommitFiles(CommitFiles {
                    table: dst,
                    path: dst_isdb,
                }),
            ],
        })
    }

    fn plan_select_query(
        &self,
        q: &sql::SelectQuery,
    ) -> errors::Result<QueryPlan> {
        let table = self.metastore.tables.get_table_by_name(&q.table_name)?;
        let files = table.get_data_files();
        Ok(QueryPlan {
            plan: vec![QueryPlanNode::FullScan(FullScan { table, files })],
        })
    }
}

pub type QueryReference = Arc<Query>;

pub struct Query {
    id: uuid::Uuid,
    def: sql::QueryDefinition,
    status: sql::QueryStatus,
}

impl Query {
    fn new(def: sql::QueryDefinition) -> Query {
        Query {
            id: uuid::Uuid::new_v4(),
            def,
            status: sql::QueryStatus::Created,
        }
    }

    pub fn id(&self) -> &uuid::Uuid {
        &self.id
    }

    pub fn definition(&self) -> &sql::QueryDefinition {
        &self.def
    }

    pub fn status(&self) -> &sql::QueryStatus {
        &self.status
    }
}

pub struct QueryExecutor {
    queries: tokio::sync::RwLock<HashMap<uuid::Uuid, Arc<Query>>>,
}

pub type QueriesReadGuard<'a> =
    tokio::sync::RwLockReadGuard<'a, HashMap<uuid::Uuid, QueryReference>>;

impl QueryExecutor {
    pub fn new() -> Self {
        QueryExecutor {
            queries: tokio::sync::RwLock::new(HashMap::new()),
        }
    }

    pub async fn submit(
        &self,
        def: sql::QueryDefinition,
        plan: QueryPlan,
    ) -> errors::Result<QueryReference> {
        let query_ref = Arc::new(Query::new(def));
        self.queries
            .write()
            .await
            .insert(query_ref.id, query_ref.clone());
        tokio::spawn(Self::execute_query(query_ref.clone(), plan));
        Ok(query_ref)
    }

    pub async fn get_query(
        &self,
        id: uuid::Uuid,
    ) -> errors::Result<QueryReference> {
        self.queries.read().await.get(&id).cloned().ok_or_else(|| {
            errors::DatabaseError::QueryNotFound { id: id.to_string() }
        })
    }

    pub async fn queries(&self) -> QueriesReadGuard<'_> {
        self.queries.read().await
    }

    async fn execute_query(query: QueryReference, plan: QueryPlan) {}
}
