use std::path::PathBuf;
use std::sync::Arc;

use crate::{errors, sql, tables};
use sql::QueryDefinition;

enum QueryPlan {
    ReadFromFile { path: PathBuf, limit: usize },
    MergeToFile { children: Vec<Arc<QueryPlan>> },
    CompoundPlan { plans: Vec<Box<QueryPlan>> },
    ResolveTable { name: String },
}

pub struct QueryPlanner {}

impl QueryPlanner {
    pub fn plan(&self, query: QueryDefinition) -> errors::Result<QueryPlan> {
        match query {
            QueryDefinition::Copy(q) => self.plan_copy_query(q),
            QueryDefinition::Select(q) => self.plan_select_query(q),
        }
    }

    fn plan_copy_query(&self, q: sql::CopyQuery) -> errors::Result<QueryPlan> {}

    fn plan_select_query(
        &self,
        q: sql::SelectQuery,
    ) -> errors::Result<QueryPlan> {
    }
}

pub struct QueryExecutor {}

struct ExecutionContext {
    table: tables::TableReference,
}

impl QueryExecutor {
    pub async fn execute(&self, plan: QueryPlan) {
        // ...
    }
}
