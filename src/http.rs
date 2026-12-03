use axum::Router;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::{get, post, put};

pub async fn serve(
    address: std::net::IpAddr,
    port: u16,
) -> Result<(), std::io::Error> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pdb=debug,tower_http=debug".into()),
        )
        .init();
    let service = setup_http_service();

    let listener = tokio::net::TcpListener::bind((address, port)).await?;
    tracing::info!("listening on {}", listener.local_addr()?);
    axum::serve(listener, service).await
}

fn setup_http_service() -> Router {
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
}

async fn handle_tables_get() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_table_get(Path(table_id): Path<String>) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_table_delete(Path(table_id): Path<String>) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_table_put() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_queries_get() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_query_get(Path(query_id): Path<String>) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_query_post() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_result_get(Path(query_id): Path<String>) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_error_get(Path(query_id): Path<String>) -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}

async fn handle_system_info_get() -> StatusCode {
    StatusCode::NOT_IMPLEMENTED
}
