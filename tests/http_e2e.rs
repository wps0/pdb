use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Request, StatusCode};
use axum::{Json, Router};
use pdb::{http, service, sql};
use serde::Deserialize;
use tempfile::TempDir;
use tower::Service;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShallowTable {
    table_id: String,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShallowQuery {
    query_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct QueryInfo {
    status: sql::QueryStatus,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Batch {
    row_count: i32,
    columns: Vec<Vec<i64>>,
}

fn run_test<F, Fut>(f: F)
where
    F: FnOnce(Router, TempDir) -> Fut,
    Fut: Future<Output = ()>,
{
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let dir = TempDir::new().unwrap();
        let db = Arc::new(service::Database::new(dir.path()).await.unwrap());
        f(http::setup_http_service(db), dir).await;
    });
}

async fn send(
    app: &mut Router,
    method: &str,
    uri: &str,
    body: &str,
) -> (StatusCode, Bytes) {
    let mut req = Request::builder().method(method).uri(uri);
    if !body.is_empty() {
        req = req.header("content-type", "application/json");
    }
    let resp = app
        .call(req.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    (
        status,
        to_bytes(resp.into_body(), usize::MAX).await.unwrap(),
    )
}

fn decode<T: for<'de> Deserialize<'de>>(bytes: &Bytes) -> T {
    Json::<T>::from_bytes(bytes).unwrap().0
}

async fn create_nums_table(app: &mut Router) -> String {
    let body = r#"{"name":"nums","columns":[{"name":"x","type":"INT64"}]}"#;
    let (status, resp) = send(app, "PUT", "/table", body).await;
    assert_eq!(status, StatusCode::OK);
    decode(&resp)
}

async fn submit_and_wait(
    app: &mut Router,
    body: &str,
) -> (String, sql::QueryStatus) {
    let (status, resp) = send(app, "POST", "/query", body).await;
    assert_eq!(status, StatusCode::OK);
    let id: String = decode(&resp);
    let uri = format!("/query/{id}");
    for _ in 0..200 {
        let (_, b) = send(app, "GET", &uri, "").await;
        let q: QueryInfo = decode(&b);
        if q.status == sql::QueryStatus::Completed
            || q.status == sql::QueryStatus::Failed
        {
            return (id, q.status);
        }
        tokio::task::yield_now().await;
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!("query {id} timed out");
}

#[test]
fn test_system_info_get() {
    run_test(|mut app, _| async move {
        let (status, body) = send(&mut app, "GET", "/system/info", "").await;
        assert_eq!(status, StatusCode::OK);
        assert!(str::from_utf8(&body).unwrap().contains("1.0.0"));
    });
}

#[test]
fn test_table_put() {
    run_test(|mut app, _| async move {
        assert!(!create_nums_table(&mut app).await.is_empty());
        let dup = r#"{"name":"nums","columns":[{"name":"x","type":"INT64"}]}"#;

        let (status, _) = send(&mut app, "PUT", "/table", dup).await;

        assert_eq!(status, StatusCode::BAD_REQUEST);
    });
}

#[test]
fn test_tables_get() {
    run_test(|mut app, _| async move {
        let id = create_nums_table(&mut app).await;

        let (status, body) = send(&mut app, "GET", "/tables", "").await;

        assert_eq!(status, StatusCode::OK);
        let tables: Vec<ShallowTable> = decode(&body);
        assert_eq!(tables.len(), 1);
        assert_eq!(
            (&tables[0].table_id, tables[0].name.as_str()),
            (&id, "nums")
        );
    });
}

#[test]
fn test_table_get() {
    run_test(|mut app, _| async move {
        let id = create_nums_table(&mut app).await;

        let (status, body) =
            send(&mut app, "GET", &format!("/table/{id}"), "").await;

        assert_eq!(status, StatusCode::OK);
        assert!(str::from_utf8(&body).unwrap().contains("\"nums\""));
    });
}

#[test]
fn test_table_delete() {
    run_test(|mut app, dir| async move {
        let id = create_nums_table(&mut app).await;
        let uri = format!("/table/{id}");

        let (status, _) = send(&mut app, "DELETE", &uri, "").await;

        assert_eq!(status, StatusCode::OK);
        assert!(!dir.path().join("table").join(&id).exists());

        let (status, _) = send(&mut app, "GET", &uri, "").await;

        assert_eq!(status, StatusCode::NOT_FOUND);
    });
}

#[test]
fn test_query_post() {
    run_test(|mut app, _| async move {
        let bad = r#"{"queryDefinition":{"tableName":"missing"}}"#;

        let (status, _) = send(&mut app, "POST", "/query", bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);

        create_nums_table(&mut app).await;
        let ok = r#"{"queryDefinition":{"tableName":"nums"}}"#;
        let (status, _) = send(&mut app, "POST", "/query", ok).await;
        assert_eq!(status, StatusCode::OK);
    });
}

#[test]
fn test_queries_get() {
    run_test(|mut app, _| async move {
        create_nums_table(&mut app).await;
        let (qid, _) = submit_and_wait(
            &mut app,
            r#"{"queryDefinition":{"tableName":"nums"}}"#,
        )
        .await;

        let (status, body) = send(&mut app, "GET", "/queries", "").await;

        assert_eq!(status, StatusCode::OK);
        let list: Vec<ShallowQuery> = decode(&body);
        assert_eq!(list[0].query_id, qid);
    });
}

#[test]
fn test_query_get() {
    run_test(|mut app, _| async move {
        create_nums_table(&mut app).await;

        let (_, st) = submit_and_wait(
            &mut app,
            r#"{"queryDefinition":{"tableName":"nums"}}"#,
        )
        .await;

        assert_eq!(st, sql::QueryStatus::Completed);
    });
}

#[test]
fn test_result_get() {
    run_test(|mut app, dir| async move {
        create_nums_table(&mut app).await;

        let csv = dir.path().join("nums.csv");
        std::fs::write(&csv, "10\n20\n").unwrap();
        let copy = format!(
            r#"{{"queryDefinition":{{"sourceFilepath":"{}","destinationTableName":"nums"}}}}"#,
            csv.display()
        );
        let (_, st) = submit_and_wait(&mut app, &copy).await;
        assert_eq!(st, sql::QueryStatus::Completed);

        let (sel_id, _) = submit_and_wait(
            &mut app,
            r#"{"queryDefinition":{"tableName":"nums"}}"#,
        )
        .await;
        let (status, body) = send(
            &mut app,
            "GET",
            &format!("/result/{sel_id}"),
            r#"{"flushResult":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::OK);

        let batches: Vec<Batch> = decode(&body);
        assert_eq!(
            (batches[0].row_count, &batches[0].columns[0]),
            (2, &vec![10, 20])
        );
    });
}

#[test]
fn test_error_get() {
    run_test(|mut app, dir| async move {
        create_nums_table(&mut app).await;
        let csv = dir.path().join("bad.csv");
        std::fs::write(&csv, "not_an_int\n").unwrap();
        let copy = format!(
            r#"{{"queryDefinition":{{"sourceFilepath":"{}","destinationTableName":"nums"}}}}"#,
            csv.display()
        );

        let (qid, st) = submit_and_wait(&mut app, &copy).await;
        assert_eq!(st, sql::QueryStatus::Failed);

        let (status, _) =
            send(&mut app, "GET", &format!("/error/{qid}"), "").await;
        assert_eq!(status, StatusCode::OK);
    });
}
