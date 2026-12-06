use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QueryStatus {
    Created,
    Planning,
    Running,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
pub enum QueryDefinition {
    Copy(CopyQuery),
    Select(SelectQuery),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CopyQuery {
    pub source_filepath: String,
    pub destination_table_name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_columns: Option<Vec<String>>,
    #[serde(default)]
    pub does_csv_contain_header: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SelectQuery {
    pub table_name: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueryResultBatch {
    pub row_count: i32,
    pub columns: Vec<ResultColumn>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub enum ResultColumn {
    Int64(Vec<i64>),
    Varchar(Vec<String>),
    Bool(Vec<bool>),
}
