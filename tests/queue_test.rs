use std::time::Duration;

use rusqlite::params;
use serde_json::json;
use sqliteq::{EnqueueOptions, JobStatus, Sqliteq, SqliteqOptions};
use tempfile::{tempdir, TempDir};

async fn open_test_sqliteq(name: &str) -> sqliteq::Result<(Sqliteq, TempDir)> {
    let temp_dir = tempdir().expect("tempdir must be created");
    let db_path = temp_dir.path().join(name);
    let options = SqliteqOptions {
        fallback_poll_interval: Duration::from_millis(25),
        maintenance_interval: Duration::from_millis(25),
        ..SqliteqOptions::default()
    };
    let sqliteq = Sqliteq::open_with_options(db_path, options).await?;
    Ok((sqliteq, temp_dir))
}

#[tokio::test]
async fn enqueue_claim_ack_updates_stats() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq("ack.db").await?;
    let queue = sqliteq.queue("emails");

    let job_id = queue.enqueue(json!({ "to": "alice@example.com" })).await?;
    let job = queue.claim("worker-1").await?;
    job.ack().await?;
    let stats = queue.stats().await?;

    assert_eq!(job.id, job_id);
    assert_eq!(job.payload, json!({ "to": "alice@example.com" }));
    assert_eq!(job.status, JobStatus::Claimed);
    assert_eq!(stats.pending, 0);
    assert_eq!(stats.claimed, 0);
    assert_eq!(stats.completed, 1);

    Ok(())
}

#[tokio::test]
async fn nack_retries_and_then_moves_to_dead() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq("retry.db").await?;
    let queue = sqliteq.queue("emails");
    let options = EnqueueOptions {
        max_retries: 2,
        ..EnqueueOptions::default()
    };

    queue
        .enqueue_with(json!({ "to": "bob@example.com" }), options)
        .await?;
    let first_job = queue.claim("worker-1").await?;
    first_job.nack("smtp failed").await?;
    let second_job = queue.claim("worker-1").await?;
    second_job.nack("smtp failed again").await?;
    let stats = queue.stats().await?;

    assert_eq!(first_job.attempt, 1);
    assert_eq!(second_job.attempt, 2);
    assert_eq!(stats.pending, 0);
    assert_eq!(stats.dead, 1);

    Ok(())
}

#[tokio::test]
async fn priority_and_run_at_control_claim_order() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq("priority.db").await?;
    let queue = sqliteq.queue("emails");
    let scheduled_options = EnqueueOptions {
        priority: 100,
        run_at: Some("2999-01-01T00:00:00".to_owned()),
        ..EnqueueOptions::default()
    };
    let urgent_options = EnqueueOptions {
        priority: 10,
        ..EnqueueOptions::default()
    };

    queue
        .enqueue_with(json!({ "kind": "scheduled" }), scheduled_options)
        .await?;
    queue.enqueue(json!({ "kind": "normal" })).await?;
    queue
        .enqueue_with(json!({ "kind": "urgent" }), urgent_options)
        .await?;

    let first_job = queue.claim("worker-1").await?;
    let second_job = queue.claim("worker-1").await?;

    assert_eq!(first_job.payload, json!({ "kind": "urgent" }));
    assert_eq!(second_job.payload, json!({ "kind": "normal" }));

    Ok(())
}

#[tokio::test]
async fn transactional_enqueue_commits_with_business_write() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq("transaction.db").await?;
    let queue = sqliteq.queue("emails");
    let connection = sqliteq.connection()?;
    connection.execute(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, total INTEGER NOT NULL)",
        [],
    )?;

    sqliteq
        .transaction(|transaction| {
            transaction.execute(
                "INSERT INTO orders (id, total) VALUES (?1, ?2)",
                params![42, 99],
            )?;
            queue.enqueue_in_tx(transaction, json!({ "order_id": 42 }))?;
            Ok(())
        })
        .await?;

    let job = queue.claim("worker-1").await?;
    let order_total = connection.query_row(
        "SELECT total FROM orders WHERE id = ?1",
        params![42],
        |row| row.get::<_, i64>(0),
    )?;

    assert_eq!(job.payload, json!({ "order_id": 42 }));
    assert_eq!(order_total, 99);

    Ok(())
}

#[tokio::test]
async fn claim_batch_returns_requested_jobs_without_duplicates() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq("batch.db").await?;
    let queue = sqliteq.queue("emails");

    queue.enqueue(json!({ "index": 1 })).await?;
    queue.enqueue(json!({ "index": 2 })).await?;
    queue.enqueue(json!({ "index": 3 })).await?;

    let jobs = queue.claim_batch("worker-1", 2).await?;
    let stats = queue.stats().await?;

    assert_eq!(jobs.len(), 2);
    assert_ne!(jobs[0].id, jobs[1].id);
    assert_eq!(stats.pending, 1);
    assert_eq!(stats.claimed, 2);

    Ok(())
}
