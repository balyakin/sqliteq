use std::time::Duration;

use serde_json::json;
use sqliteq::{Sqliteq, SqliteqOptions};
use tempfile::tempdir;

#[tokio::test]
async fn second_connection_enqueue_wakes_waiting_worker() -> sqliteq::Result<()> {
    let temp_dir = tempdir().expect("tempdir must be created");
    let db_path = temp_dir.path().join("watcher.db");
    let options = SqliteqOptions {
        fallback_poll_interval: Duration::from_secs(5),
        maintenance_interval: Duration::from_secs(5),
        ..SqliteqOptions::default()
    };
    let first_sqliteq = Sqliteq::open_with_options(&db_path, options.clone()).await?;
    let second_sqliteq = Sqliteq::open_with_options(&db_path, options).await?;
    let first_queue = first_sqliteq.queue("emails");
    let second_queue = second_sqliteq.queue("emails");

    let worker = tokio::spawn(async move { first_queue.claim("worker-1").await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    second_queue
        .enqueue(json!({ "to": "alice@example.com" }))
        .await?;
    let job = tokio::time::timeout(Duration::from_secs(2), worker)
        .await
        .expect("worker must wake before fallback")??;

    assert_eq!(job.payload, json!({ "to": "alice@example.com" }));
    assert_eq!(first_sqliteq.fallback_wakes(), 0);

    Ok(())
}
