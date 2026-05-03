use thiserror::Error;

pub type Result<T> = std::result::Result<T, SqliteqError>;

#[derive(Debug, Error)]
pub enum SqliteqError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("watcher error: {0}")]
    Watcher(#[from] notify::Error),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("background task failed: {0}")]
    Join(#[from] tokio::task::JoinError),

    #[error("queue '{0}' is empty")]
    QueueEmpty(String),

    #[error("job {0} not found")]
    JobNotFound(i64),

    #[error("job {0} is not in claimed status")]
    JobNotClaimed(i64),

    #[error("invalid job status: {0}")]
    InvalidStatus(String),

    #[error("invalid duration: {0}")]
    InvalidDuration(String),

    #[error("invalid cron expression: {0}")]
    InvalidCron(String),

    #[error("lock acquisition failed: {0}")]
    LockFailed(String),

    #[error("timeout waiting for job")]
    Timeout,
}
