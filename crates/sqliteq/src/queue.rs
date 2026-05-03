use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rusqlite::{params, Connection, OptionalExtension, Row, Transaction};

use crate::db::{run_database, send_wake, Core, Sqliteq};
use crate::error::{Result, SqliteqError};
use crate::types::{
    EnqueueOptions, Job, JobStatus, QueueStats, StoredJob, STATUS_CLAIMED, STATUS_COMPLETED,
    STATUS_DEAD, STATUS_FAILED, STATUS_PENDING,
};

const CLAIM_ONE_SQL: &str = r#"
UPDATE _sqliteq_jobs
SET status = 'claimed',
    claimed_by = ?1,
    claimed_at = strftime('%Y-%m-%dT%H:%M:%f', 'now'),
    attempt = attempt + 1,
    updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now')
WHERE id = (
    SELECT id FROM _sqliteq_jobs
    WHERE queue = ?2
      AND status = 'pending'
      AND (run_at IS NULL OR run_at <= strftime('%Y-%m-%dT%H:%M:%f', 'now'))
    ORDER BY priority DESC, created_at ASC
    LIMIT 1
)
RETURNING id, queue, payload, status, attempt, created_at, claimed_by, error;
"#;

const ENQUEUE_SQL: &str = r#"
INSERT INTO _sqliteq_jobs (queue, payload, priority, max_retries, timeout_s, run_at)
VALUES (?1, ?2, ?3, ?4, ?5, ?6)
RETURNING id;
"#;

const RESTORE_EXPIRED_SQL: &str = r#"
UPDATE _sqliteq_jobs
SET status = CASE
        WHEN attempt >= max_retries THEN 'dead'
        ELSE 'pending'
    END,
    claimed_by = NULL,
    claimed_at = NULL,
    updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now'),
    error = CASE
        WHEN attempt >= max_retries THEN 'timeout: max retries exceeded'
        ELSE 'timeout: returned to pending'
    END
WHERE status = 'claimed'
  AND claimed_at < strftime('%Y-%m-%dT%H:%M:%f', 'now', '-' || timeout_s || ' seconds');
"#;

#[derive(Clone)]
pub struct Queue {
    pub(crate) core: Arc<Core>,
    pub(crate) name: String,
}

enum WakeSource {
    Watcher,
    Fallback,
}

impl Queue {
    pub(crate) fn new(core: Arc<Core>, name: String) -> Self {
        Self { core, name }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub async fn enqueue(&self, payload: serde_json::Value) -> Result<i64> {
        self.enqueue_with(payload, EnqueueOptions::default()).await
    }

    pub async fn enqueue_with(
        &self,
        payload: serde_json::Value,
        options: EnqueueOptions,
    ) -> Result<i64> {
        let queue_name = self.name.clone();
        let core = self.core.clone();
        let payload_text = serde_json::to_string(&payload)?;
        let job_id = run_database(core.clone(), move |connection| {
            enqueue_job(connection, &queue_name, &payload_text, &options)
        })
        .await?;

        send_wake(&core);

        Ok(job_id)
    }

    pub fn enqueue_in_tx(
        &self,
        transaction: &Transaction<'_>,
        payload: serde_json::Value,
    ) -> Result<i64> {
        self.enqueue_in_tx_with(transaction, payload, EnqueueOptions::default())
    }

    pub fn enqueue_in_tx_with(
        &self,
        transaction: &Transaction<'_>,
        payload: serde_json::Value,
        options: EnqueueOptions,
    ) -> Result<i64> {
        let payload_text = serde_json::to_string(&payload)?;
        let job_id = transaction.query_row(
            ENQUEUE_SQL,
            params![
                self.name,
                payload_text,
                options.priority,
                options.max_retries,
                options.timeout_s,
                options.run_at
            ],
            |row| row.get(0),
        )?;

        Ok(job_id)
    }

    pub async fn claim(&self, worker_id: impl Into<String>) -> Result<Job> {
        let worker_id = worker_id.into();
        let mut wake_source = WakeSource::Watcher;

        loop {
            let jobs = self.try_claim_records(worker_id.clone(), 1).await?;

            if let Some(job) = jobs.into_iter().next() {
                if matches!(wake_source, WakeSource::Fallback) {
                    self.core.fallback_wakes.fetch_add(1, Ordering::Relaxed);
                }

                return Ok(job);
            }

            wake_source = self.wait_for_wake().await?;
        }
    }

    pub async fn claim_batch(
        &self,
        worker_id: impl Into<String>,
        max_jobs: usize,
    ) -> Result<Vec<Job>> {
        if max_jobs == 0 {
            return Ok(Vec::new());
        }

        let worker_id = worker_id.into();
        let mut wake_source = WakeSource::Watcher;

        loop {
            let jobs = self.try_claim_records(worker_id.clone(), max_jobs).await?;

            if !jobs.is_empty() {
                if matches!(wake_source, WakeSource::Fallback) {
                    self.core.fallback_wakes.fetch_add(1, Ordering::Relaxed);
                }

                return Ok(jobs);
            }

            wake_source = self.wait_for_wake().await?;
        }
    }

    pub async fn try_claim(&self, worker_id: impl Into<String>) -> Result<Option<Job>> {
        let mut jobs = self.try_claim_records(worker_id.into(), 1).await?;
        Ok(jobs.pop())
    }

    pub async fn stats(&self) -> Result<QueueStats> {
        let queue_name = self.name.clone();
        let core = self.core.clone();

        run_database(core, move |connection| {
            get_queue_stats(connection, &queue_name)
        })
        .await
    }

    async fn try_claim_records(&self, worker_id: String, max_jobs: usize) -> Result<Vec<Job>> {
        let queue_name = self.name.clone();
        let core = self.core.clone();
        let records = run_database(core.clone(), move |connection| {
            restore_expired_jobs(connection)?;
            claim_job_records(connection, &queue_name, &worker_id, max_jobs)
        })
        .await?;

        let mut jobs = Vec::with_capacity(records.len());

        for record in records {
            jobs.push(record.into_job(core.clone())?);
        }

        Ok(jobs)
    }

    async fn wait_for_wake(&self) -> Result<WakeSource> {
        let mut receiver = self.core.wake_tx.subscribe();
        let fallback_interval = self.core.options.fallback_poll_interval;

        tokio::select! {
            result = receiver.recv() => {
                match result {
                    Ok(_) => Ok(WakeSource::Watcher),
                    Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => Ok(WakeSource::Watcher),
                    Err(tokio::sync::broadcast::error::RecvError::Closed) => Err(SqliteqError::Timeout),
                }
            }
            _ = tokio::time::sleep(fallback_interval) => Ok(WakeSource::Fallback),
        }
    }
}

impl Job {
    pub async fn ack(&self) -> Result<()> {
        let job_id = self.id;
        let core = self.core.clone();

        run_database(core, move |connection| {
            let changed_rows = connection.execute(
                "UPDATE _sqliteq_jobs SET status = ?1, updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now') \
                 WHERE id = ?2 AND status = ?3",
                params![STATUS_COMPLETED, job_id, STATUS_CLAIMED],
            )?;

            ensure_claimed_job_changed(connection, job_id, changed_rows)?;
            Ok(())
        })
        .await
    }

    pub async fn nack(&self, error: impl Into<String>) -> Result<()> {
        let error = error.into();
        let job_id = self.id;
        let core = self.core.clone();

        run_database(core.clone(), move |connection| {
            let changed_rows = connection.execute(
                "UPDATE _sqliteq_jobs \
                 SET status = CASE WHEN attempt >= max_retries THEN ?1 ELSE ?2 END, \
                     claimed_by = NULL, \
                     claimed_at = NULL, \
                     updated_at = strftime('%Y-%m-%dT%H:%M:%f', 'now'), \
                     error = ?3 \
                 WHERE id = ?4 AND status = ?5",
                params![STATUS_DEAD, STATUS_PENDING, error, job_id, STATUS_CLAIMED],
            )?;

            ensure_claimed_job_changed(connection, job_id, changed_rows)?;
            Ok(())
        })
        .await?;

        send_wake(&core);
        Ok(())
    }
}

impl Sqliteq {
    pub async fn stats(&self) -> Result<Vec<QueueStats>> {
        let core = self.core.clone();
        run_database(core, get_all_stats).await
    }

    pub async fn purge(&self, status: Option<JobStatus>, older_than: Duration) -> Result<usize> {
        let core = self.core.clone();
        run_database(core, move |connection| {
            purge_jobs(connection, status, older_than)
        })
        .await
    }
}

pub(crate) fn restore_expired_jobs(connection: &Connection) -> Result<usize> {
    let changed_rows = connection.execute(RESTORE_EXPIRED_SQL, [])?;
    Ok(changed_rows)
}

fn enqueue_job(
    connection: &Connection,
    queue_name: &str,
    payload_text: &str,
    options: &EnqueueOptions,
) -> Result<i64> {
    let job_id = connection.query_row(
        ENQUEUE_SQL,
        params![
            queue_name,
            payload_text,
            options.priority,
            options.max_retries,
            options.timeout_s,
            options.run_at
        ],
        |row| row.get(0),
    )?;

    Ok(job_id)
}

fn claim_job_records(
    connection: &Connection,
    queue_name: &str,
    worker_id: &str,
    max_jobs: usize,
) -> Result<Vec<StoredJob>> {
    let mut records = Vec::with_capacity(max_jobs);

    for _ in 0..max_jobs {
        let record = claim_one_job_record(connection, queue_name, worker_id)?;

        if let Some(record) = record {
            records.push(record);
        } else {
            break;
        }
    }

    Ok(records)
}

fn claim_one_job_record(
    connection: &Connection,
    queue_name: &str,
    worker_id: &str,
) -> Result<Option<StoredJob>> {
    let record = connection
        .query_row(
            CLAIM_ONE_SQL,
            params![worker_id, queue_name],
            read_stored_job,
        )
        .optional()?;

    Ok(record)
}

fn read_stored_job(row: &Row<'_>) -> rusqlite::Result<StoredJob> {
    Ok(StoredJob {
        id: row.get("id")?,
        queue: row.get("queue")?,
        payload: row.get("payload")?,
        status: row.get("status")?,
        attempt: row.get("attempt")?,
        created_at: row.get("created_at")?,
        claimed_by: row.get("claimed_by")?,
        error: row.get("error")?,
    })
}

fn ensure_claimed_job_changed(
    connection: &Connection,
    job_id: i64,
    changed_rows: usize,
) -> Result<()> {
    if changed_rows > 0 {
        return Ok(());
    }

    let existing_job = connection
        .query_row(
            "SELECT id FROM _sqliteq_jobs WHERE id = ?1",
            params![job_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?;

    if existing_job.is_some() {
        Err(SqliteqError::JobNotClaimed(job_id))
    } else {
        Err(SqliteqError::JobNotFound(job_id))
    }
}

fn get_queue_stats(connection: &Connection, queue_name: &str) -> Result<QueueStats> {
    let stats = connection
        .query_row(
            "SELECT queue, \
                    SUM(CASE WHEN status = ?1 THEN 1 ELSE 0 END), \
                    SUM(CASE WHEN status = ?2 THEN 1 ELSE 0 END), \
                    SUM(CASE WHEN status = ?3 THEN 1 ELSE 0 END), \
                    SUM(CASE WHEN status = ?4 THEN 1 ELSE 0 END), \
                    SUM(CASE WHEN status = ?5 THEN 1 ELSE 0 END) \
             FROM _sqliteq_jobs \
             WHERE queue = ?6 \
             GROUP BY queue",
            params![
                STATUS_PENDING,
                STATUS_CLAIMED,
                STATUS_COMPLETED,
                STATUS_FAILED,
                STATUS_DEAD,
                queue_name
            ],
            |row| {
                Ok(QueueStats {
                    queue: row.get(0)?,
                    pending: row.get(1)?,
                    claimed: row.get(2)?,
                    completed: row.get(3)?,
                    failed: row.get(4)?,
                    dead: row.get(5)?,
                })
            },
        )
        .optional()?;

    Ok(stats.unwrap_or_else(|| QueueStats {
        queue: queue_name.to_owned(),
        ..QueueStats::default()
    }))
}

fn get_all_stats(connection: &mut Connection) -> Result<Vec<QueueStats>> {
    let mut statement = connection.prepare(
        "SELECT queue, \
                SUM(CASE WHEN status = ?1 THEN 1 ELSE 0 END), \
                SUM(CASE WHEN status = ?2 THEN 1 ELSE 0 END), \
                SUM(CASE WHEN status = ?3 THEN 1 ELSE 0 END), \
                SUM(CASE WHEN status = ?4 THEN 1 ELSE 0 END), \
                SUM(CASE WHEN status = ?5 THEN 1 ELSE 0 END) \
         FROM _sqliteq_jobs \
         GROUP BY queue \
         ORDER BY queue",
    )?;

    let rows = statement.query_map(
        params![
            STATUS_PENDING,
            STATUS_CLAIMED,
            STATUS_COMPLETED,
            STATUS_FAILED,
            STATUS_DEAD
        ],
        |row| {
            Ok(QueueStats {
                queue: row.get(0)?,
                pending: row.get(1)?,
                claimed: row.get(2)?,
                completed: row.get(3)?,
                failed: row.get(4)?,
                dead: row.get(5)?,
            })
        },
    )?;

    let mut stats = Vec::new();

    for row in rows {
        stats.push(row?);
    }

    Ok(stats)
}

fn purge_jobs(
    connection: &Connection,
    status: Option<JobStatus>,
    older_than: Duration,
) -> Result<usize> {
    let older_than_seconds = older_than.as_secs().to_string();
    let changed_rows = if let Some(status) = status {
        connection.execute(
            "DELETE FROM _sqliteq_jobs \
             WHERE status = ?1 \
               AND updated_at < strftime('%Y-%m-%dT%H:%M:%f', 'now', '-' || ?2 || ' seconds')",
            params![status.as_str(), older_than_seconds],
        )?
    } else {
        connection.execute(
            "DELETE FROM _sqliteq_jobs \
             WHERE status IN (?1, ?2) \
               AND updated_at < strftime('%Y-%m-%dT%H:%M:%f', 'now', '-' || ?3 || ' seconds')",
            params![STATUS_COMPLETED, STATUS_DEAD, older_than_seconds],
        )?
    };

    Ok(changed_rows)
}
