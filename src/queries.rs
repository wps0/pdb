use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use crate::metastore::{self};
use crate::{errors, sql, tables};
use sql::QueryDefinition;

struct QueryPlan {
    plan: Vec<QueryPlanNode>,
}

enum QueryPlanNode {
    FullScan {
        table: tables::TableReference,
        files: Vec<PathBuf>,
    },
    // Copies a fragment of a CSV file to a new ISDB file.
    CsvCopy {
        src_csv: PathBuf,
        dst_isdb: PathBuf,
        rows_from: usize,
        rows_to: Option<usize>,
        // CSV column idx -> column id.
        column_mapping: Vec<usize>,
    },
    // Makes the rows in the files visible for other queries atomically.
    CommitFiles {
        table: tables::TableReference,
        path: Vec<PathBuf>,
    },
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
        query: QueryDefinition,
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
        q: sql::CopyQuery,
    ) -> errors::Result<QueryPlan> {
        let dst = self
            .metastore
            .tables
            .get_table_by_name(&q.destination_table_name)?;
        let dst_isdb = dst.make_temp_data_file().await?;

        Ok(QueryPlan {
            plan: vec![
                QueryPlanNode::CsvCopy {
                    src_csv: PathBuf::from(q.source_filepath),
                    dst_isdb: dst_isdb.clone(),
                    rows_from: 0,
                    rows_to: None,
                    column_mapping: Self::build_column_mapping(
                        &dst,
                        &q.destination_columns.unwrap(),
                    )?,
                },
                QueryPlanNode::CommitFiles {
                    table: dst,
                    path: vec![dst_isdb],
                },
            ],
        })
    }

    fn plan_select_query(
        &self,
        q: sql::SelectQuery,
    ) -> errors::Result<QueryPlan> {
        let table = self.metastore.tables.get_table_by_name(&q.table_name)?;
        let files = table.get_data_files();
        Ok(QueryPlan {
            plan: vec![QueryPlanNode::FullScan { table, files }],
        })
    }
}

pub type QueryReference = Arc<Query>;

pub struct Query {
    id: uuid::Uuid,
    status: sql::QueryStatus,
    plan: QueryPlan,
}

impl Query {
    fn new(plan: QueryPlan) -> Query {
        Query {
            id: uuid::Uuid::new_v4(),
            status: sql::QueryStatus::Created,
            plan,
        }
    }

    pub fn status(&self) -> &sql::QueryStatus {
        &self.status
    }
}

pub struct QueryExecutor {
    queries: HashMap<uuid::Uuid, Arc<Query>>,
}

impl QueryExecutor {
    pub async fn submit(
        &mut self,
        plan: QueryPlan,
    ) -> errors::Result<QueryReference> {
        let query = Arc::new(Query::new(plan));
        self.queries.insert(query.id, query.clone()).unwrap();
        tokio::spawn(Self::execute_query(query.clone()));
        Ok(query)
    }

    async fn execute_query(query: QueryReference) {}
}
