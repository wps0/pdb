use std::sync::Arc;

use axum::extract::rejection::JsonRejection;
use axum::extract::{FromRequest, Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use errors::DatabaseError;
use serde::{Deserialize, Serialize};

use crate::service::Database;
use crate::sql::{
    QueryDefinition, QueryResultBatch, QueryStatus, ResultColumn,
};
use crate::{errors, storage};

#[derive(Serialize)]
struct ErrorDto {
    message: String,
}

#[derive(Serialize)]
struct MultipleProblemsErrorDto {
    problems: Vec<ProblemDto>,
}

#[derive(Serialize)]
struct ProblemDto {
    error: String,
}

impl IntoResponse for errors::DatabaseError {
    fn into_response(self) -> Response {
        match self {
            DatabaseError::TableNotFound { name } => (
                StatusCode::NOT_FOUND,
                Json(ErrorDto {
                    message: format!("table '{name}' not found"),
                }),
            )
                .into_response(),
            DatabaseError::TableAlreadyExists { name } => (
                StatusCode::BAD_REQUEST,
                Json(MultipleProblemsErrorDto {
                    problems: vec![ProblemDto {
                        error: format!("table '{name}' already exists"),
                    }],
                }),
            )
                .into_response(),
            DatabaseError::InvalidTableSchema { reason } => (
                StatusCode::BAD_REQUEST,
                Json(MultipleProblemsErrorDto {
                    problems: vec![ProblemDto { error: reason }],
                }),
            )
                .into_response(),
            DatabaseError::InvalidData { reason } => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorDto {
                    message: "internal server error: ".to_owned() + &reason,
                }),
            )
                .into_response(),
            DatabaseError::IoError { error } => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ErrorDto {
                    message: "internal server error".to_owned()
                        + &error.to_string(),
                }),
            )
                .into_response(),
            DatabaseError::QueryNotFound { id } => (
                StatusCode::NOT_FOUND,
                Json(ErrorDto {
                    message: format!("query '{id}' not found"),
                }),
            )
                .into_response(),
        }
    }
}

impl From<DatabaseError> for Response {
    fn from(err: DatabaseError) -> Response {
        err.into_response()
    }
}

#[derive(Serialize, Deserialize)]
struct TableSchemaDto {
    name: String,
    columns: Vec<ColumnDto>,
}

#[derive(Serialize, Deserialize)]
struct ColumnDto {
    name: String,
    #[serde(rename = "type")]
    col_type: ColumnTypeDto,
}

impl TryFrom<&crate::pdb_proto::Column> for ColumnDto {
    type Error = DatabaseError;

    fn try_from(c: &crate::pdb_proto::Column) -> errors::Result<Self> {
        use crate::pdb_proto::column::Type;
        let col_type = match c.r#type() {
            Type::Int64 => ColumnTypeDto::Int64,
            Type::Varchar => ColumnTypeDto::Varchar,
            Type::Bool => ColumnTypeDto::Bool,
            Type::Unspecified => {
                return Err(DatabaseError::InvalidData {
                    reason: format!("unspecified type on column '{}'", c.name),
                });
            }
        };
        Ok(Self {
            name: c.name.clone(),
            col_type,
        })
    }
}

impl TryFrom<&crate::metastore::Table> for TableSchemaDto {
    type Error = DatabaseError;

    fn try_from(table: &crate::metastore::Table) -> errors::Result<Self> {
        let columns = table
            .columns()
            .iter()
            .map(ColumnDto::try_from)
            .collect::<errors::Result<_>>()?;
        Ok(Self {
            name: table.name().to_owned(),
            columns,
        })
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum ColumnTypeDto {
    Int64,
    Varchar,
    #[serde(alias = "BOOLEAN")]
    Bool,
}

impl From<ColumnDto> for crate::pdb_proto::Column {
    fn from(c: ColumnDto) -> Self {
        let t = match c.col_type {
            ColumnTypeDto::Int64 => crate::pdb_proto::column::Type::Int64,
            ColumnTypeDto::Varchar => crate::pdb_proto::column::Type::Varchar,
            ColumnTypeDto::Bool => crate::pdb_proto::column::Type::Bool,
        };
        Self {
            name: c.name,
            r#type: t as i32,
        }
    }
}

#[derive(Serialize)]
struct ShallowTableDto {
    #[serde(rename = "tableId")]
    table_id: String,
    name: String,
}

impl From<&crate::metastore::Table> for ShallowTableDto {
    fn from(table: &crate::metastore::Table) -> Self {
        Self {
            table_id: table.id().to_string(),
            name: table.name().to_owned(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ShallowQueryDto {
    query_id: String,
    status: QueryStatus,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QueryDto {
    query_id: String,
    status: QueryStatus,
    is_result_available: bool,
    query_definition: QueryDefinition,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ExecuteQueryRequestDto {
    query_definition: QueryDefinition,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetQueryResultRequestDto {
    #[serde(default)]
    row_limit: Option<i32>,
    #[serde(default)]
    flush_result: bool,
}

struct ApiJson<T>(T);

struct ApiJsonRejection(JsonRejection);

impl IntoResponse for ApiJsonRejection {
    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            Json(MultipleProblemsErrorDto {
                problems: vec![ProblemDto {
                    error: self.0.body_text(),
                }],
            }),
        )
            .into_response()
    }
}

impl<S, T> FromRequest<S> for ApiJson<T>
where
    Json<T>: FromRequest<S, Rejection = JsonRejection>,
    S: Send + Sync,
{
    type Rejection = ApiJsonRejection;

    async fn from_request(
        req: axum::extract::Request,
        state: &S,
    ) -> Result<Self, Self::Rejection> {
        Json::<T>::from_request(req, state)
            .await
            .map(|Json(v)| Self(v))
            .map_err(ApiJsonRejection)
    }
}

pub async fn serve(
    address: std::net::IpAddr,
    port: u16,
    data_dir: &std::path::Path,
) -> errors::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pdb=debug,tower_http=debug".into()),
        )
        .init();
    let db = Arc::new(Database::new(data_dir).await?);
    let http_service = setup_http_service(db);

    let listener = tokio::net::TcpListener::bind((address, port)).await?;
    tracing::info!("listening on {}", listener.local_addr()?);
    axum::serve(listener, http_service).await?;
    Ok(())
}

pub fn setup_http_service(state: Arc<Database>) -> Router {
    Router::new()
        .route("/tables", get(handle_tables_get))
        .route(
            "/table/{tableId}",
            get(handle_table_get).delete(handle_table_delete),
        )
        .route("/table", put(handle_table_put))
        .route("/queries", get(handle_queries_get))
        .route("/query/{queryId}", get(handle_query_get))
        .route("/query", post(handle_query_post))
        .route("/result/{queryId}", get(handle_result_get))
        .route("/error/{queryId}", get(handle_error_get))
        .route("/system/info", get(handle_system_info_get))
        .layer(
            tower::ServiceBuilder::new()
                .layer(tower_http::trace::TraceLayer::new_for_http())
                .layer(tower_http::catch_panic::CatchPanicLayer::new()),
        )
        .with_state(state)
}

fn parse_table_id(raw: &str) -> errors::Result<uuid::Uuid> {
    match uuid::Uuid::parse_str(raw) {
        Ok(id) => Ok(id),
        Err(_) => Err(errors::DatabaseError::TableNotFound {
            name: raw.to_owned(),
        }),
    }
}

fn parse_query_id(raw: &str) -> errors::Result<uuid::Uuid> {
    match uuid::Uuid::parse_str(raw) {
        Ok(id) => Ok(id),
        Err(_) => {
            Err(errors::DatabaseError::QueryNotFound { id: raw.to_owned() })
        }
    }
}

fn bad_request(msg: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(ErrorDto {
            message: msg.to_owned(),
        }),
    )
        .into_response()
}

async fn handle_tables_get(
    State(db): State<Arc<Database>>,
) -> Json<Vec<ShallowTableDto>> {
    Json(
        db.metastore
            .tables
            .list_tables()
            .iter()
            .map(|t| ShallowTableDto::from(&**t))
            .collect(),
    )
}

async fn handle_table_get(
    State(db): State<Arc<Database>>,
    Path(table_id): Path<String>,
) -> errors::Result<Json<TableSchemaDto>> {
    let id = parse_table_id(&table_id)?;
    let table = db.get_table_by_id(id)?;
    Ok(Json(TableSchemaDto::try_from(&*table)?))
}

async fn handle_table_delete(
    State(db): State<Arc<Database>>,
    Path(table_id): Path<String>,
) -> errors::Result<StatusCode> {
    let id = parse_table_id(&table_id)?;
    db.delete_table(db.get_table_by_id(id)?).await?;
    Ok(StatusCode::OK)
}

async fn handle_table_put(
    State(db): State<Arc<Database>>,
    ApiJson(req): ApiJson<TableSchemaDto>,
) -> errors::Result<Json<String>> {
    Ok(Json(
        db.create_table(
            req.name,
            req.columns.into_iter().map(Into::into).collect(),
        )
        .await?
        .id()
        .to_string(),
    ))
}

async fn handle_queries_get(
    State(db): State<Arc<Database>>,
) -> errors::Result<Json<Vec<ShallowQueryDto>>> {
    let queries = db.executor.queries().await;
    let mut out = Vec::with_capacity(queries.len());
    for q in queries.values() {
        out.push(ShallowQueryDto {
            query_id: q.id().to_string(),
            status: q.state().await.status,
        });
    }
    Ok(Json(out))
}

async fn handle_query_get(
    State(db): State<Arc<Database>>,
    Path(query_id): Path<String>,
) -> errors::Result<Json<QueryDto>> {
    let id = parse_query_id(&query_id)?;
    let query = db.executor.get_query(id).await?;
    let state = query.state().await;

    Ok(Json(QueryDto {
        query_id: query.id().to_string(),
        status: state.status,
        is_result_available: state.result.is_some(),
        query_definition: query.definition().clone(),
    }))
}

async fn handle_query_post(
    State(db): State<Arc<Database>>,
    ApiJson(query_request): ApiJson<ExecuteQueryRequestDto>,
) -> Result<Json<String>, Response> {
    match db.execute_query(query_request.query_definition).await {
        Ok(query) => Ok(Json(query.id().to_string())),
        Err(DatabaseError::TableNotFound { name }) => Err((
            StatusCode::BAD_REQUEST,
            Json(MultipleProblemsErrorDto {
                problems: vec![ProblemDto {
                    error: format!("table '{name}' not found"),
                }],
            }),
        )
            .into_response()),
        Err(
            DatabaseError::InvalidData { reason }
            | DatabaseError::InvalidTableSchema { reason },
        ) => Err((
            StatusCode::BAD_REQUEST,
            Json(MultipleProblemsErrorDto {
                problems: vec![ProblemDto { error: reason }],
            }),
        )
            .into_response()),
        Err(other) => Err(other.into_response()),
    }
}

async fn handle_result_get(
    State(db): State<Arc<Database>>,
    Path(query_id): Path<String>,
    body: axum::body::Bytes,
) -> Result<Json<Vec<QueryResultBatch>>, Response> {
    let id = parse_query_id(&query_id)?;
    let req = if body.is_empty() {
        GetQueryResultRequestDto::default()
    } else {
        match Json::<GetQueryResultRequestDto>::from_bytes(&body) {
            Ok(Json(req)) => req,
            Err(err) => return Err(bad_request(&err.body_text())),
        }
    };
    let limit = match req.row_limit {
        Some(n) if n < 0 => return Err(bad_request("invalid rowLimit")),
        Some(n) => n as usize,
        None => usize::MAX,
    };

    let query = db.executor.get_query(id).await?;
    let state = query.state().await;
    let (files, schema) = match &state.result {
        Some(res) if state.status == QueryStatus::Completed => {
            (res.files.clone(), res.schema.clone())
        }
        _ => return Err(bad_request("query result is not available")),
    };
    let join_res = tokio::task::spawn_blocking(move || {
        read_result_sync(&files, &schema, limit)
    })
    .await;
    let batches = match join_res {
        Ok(res) => res?,
        Err(err) => {
            return Err(DatabaseError::from(std::io::Error::other(err)).into());
        }
    };
    drop(state);

    if req.flush_result {
        query.flush_result().await;
    }
    Ok(Json(batches))
}

fn read_result_sync(
    files: &[std::path::PathBuf],
    schema: &[storage::ColumnSchema],
    limit: usize,
) -> errors::Result<Vec<QueryResultBatch>> {
    let mut cols = Vec::with_capacity(schema.len());
    for col in schema {
        cols.push(match col.ctype() {
            storage::ColumnType::Int64 => ResultColumn::Int64(Vec::new()),
            storage::ColumnType::VarChar => ResultColumn::Varchar(Vec::new()),
            storage::ColumnType::Bool => ResultColumn::Bool(Vec::new()),
        });
    }

    let mut count = 0usize;
    for path in files {
        if count >= limit {
            break;
        }
        let reader = storage::DataFileReader::from_path(path)?;
        for batch in reader.batches(storage::BATCH_SIZE) {
            if count >= limit {
                break;
            }
            let batch = batch?;
            let batch_rows = batch.first().map_or(0, storage::Column::len);
            let take = batch_rows.min(limit - count);
            for (dst, src) in cols.iter_mut().zip(&batch) {
                match (dst, src) {
                    (ResultColumn::Int64(out), storage::Column::Int64(c)) => {
                        for i in 0..take {
                            out.push(c.get(i));
                        }
                    }
                    (ResultColumn::Bool(out), storage::Column::Bool(c)) => {
                        for i in 0..take {
                            out.push(c.get(i));
                        }
                    }
                    (
                        ResultColumn::Varchar(out),
                        storage::Column::VarChar(c),
                    ) => {
                        for i in 0..take {
                            out.push(
                                String::from_utf8_lossy(c.get(i)).into_owned(),
                            );
                        }
                    }
                    _ => unreachable!(),
                }
            }
            count += take;
        }
    }

    if count == 0 {
        return Ok(Vec::new());
    }
    Ok(vec![QueryResultBatch {
        row_count: count as i32,
        columns: cols,
    }])
}

async fn handle_error_get(
    State(db): State<Arc<Database>>,
    Path(query_id): Path<String>,
) -> Result<Json<MultipleProblemsErrorDto>, Response> {
    let id = uuid::Uuid::parse_str(&query_id)
        .map_err(|_| DatabaseError::QueryNotFound { id: query_id })
        .map_err(IntoResponse::into_response)?;
    let query = db
        .executor
        .get_query(id)
        .await
        .map_err(IntoResponse::into_response)?;
    let state = query.state().await;

    if state.status != QueryStatus::Failed {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(ErrorDto {
                message: "error is not available for thsi query".to_owned(),
            }),
        )
            .into_response());
    }
    Ok(Json(MultipleProblemsErrorDto {
        problems: vec![ProblemDto {
            error: state.error.clone().unwrap_or_default(),
        }],
    }))
}

#[derive(Serialize)]
struct SystemInfoDto {
    #[serde(rename = "interfaceVersion")]
    interface_version: &'static str,
    version: &'static str,
    author: &'static str,
    uptime: i64,
}

async fn handle_system_info_get(
    State(db): State<Arc<Database>>,
) -> Json<SystemInfoDto> {
    Json(SystemInfoDto {
        interface_version: "1.0.0",
        version: env!("CARGO_PKG_VERSION"),
        author: "Piotr Wieczorek (448541)",
        uptime: db.started_at.elapsed().as_secs() as i64,
    })
}
