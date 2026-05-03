use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::json;
use sqliteq::{Sqliteq, SqliteqOptions};
use tempfile::{tempdir, TempDir};
use tokio::sync::Mutex;

const JOB_COUNT: usize = 100;
const WORKER_COUNT: usize = 4;

async fn open_test_sqliteq() -> sqliteq::Result<(Sqliteq, TempDir)> {
    let temp_dir = tempdir().expect("tempdir must be created");
    let db_path = temp_dir.path().join("concurrent.db");
    let options = SqliteqOptions {
        fallback_poll_interval: Duration::from_millis(25),
        maintenance_interval: Duration::from_millis(25),
        ..SqliteqOptions::default()
    };
    let sqliteq = Sqliteq::open_with_options(db_path, options).await?;
    Ok((sqliteq, temp_dir))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_workers_claim_each_job_once() -> sqliteq::Result<()> {
    let (sqliteq, _temp_dir) = open_test_sqliteq().await?;
    let queue = sqliteq.queue("emails");
    let claimed_ids = Arc::new(Mutex::new(HashSet::new()));
    let remaining_jobs = Arc::new(Mutex::new(JOB_COUNT));

    for job_index in 0..JOB_COUNT {
        queue.enqueue(json!({ "job_index": job_index })).await?;
    }

    let mut handles = Vec::new();

    for worker_index in 0..WORKER_COUNT {
        let queue = queue.clone();
        let claimed_ids = claimed_ids.clone();
        let remaining_jobs = remaining_jobs.clone();
        let worker_id = format!("worker-{}", worker_index);

        handles.push(tokio::spawn(async move {
            loop {
                let should_continue = {
                    let mut remaining_jobs = remaining_jobs.lock().await;

                    if *remaining_jobs == 0 {
                        false
                    } else {
                        *remaining_jobs -= 1;
                        true
                    }
                };

                if !should_continue {
                    break;
                }

                let job = queue.claim(worker_id.clone()).await?;

                {
                    let mut claimed_ids = claimed_ids.lock().await;
                    claimed_ids.insert(job.id);
                }

                job.ack().await?;
            }

            sqliteq::Result::Ok(())
        }));
    }

    for handle in handles {
        handle.await??;
    }

    let claimed_ids = claimed_ids.lock().await;
    let stats = queue.stats().await?;

    assert_eq!(claimed_ids.len(), JOB_COUNT);
    assert_eq!(stats.completed, JOB_COUNT as i64);

    Ok(())
}
