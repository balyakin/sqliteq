use std::fmt::{Debug, Display, Formatter};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::db::Core;
use crate::error::{Result, SqliteqError};

pub(crate) const STATUS_CLAIMED: &str = "claimed";
pub(crate) const STATUS_COMPLETED: &str = "completed";
pub(crate) const STATUS_DEAD: &str = "dead";
pub(crate) const STATUS_FAILED: &str = "failed";
pub(crate) const STATUS_PENDING: &str = "pending";

pub const DEFAULT_PRIORITY: i32 = 0;
pub const DEFAULT_MAX_RETRIES: i32 = 3;
pub const DEFAULT_TIMEOUT_SECONDS: i32 = 300;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum JobStatus {
    Pending,
    Claimed,
    Completed,
    Failed,
    Dead,
}

impl JobStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            JobStatus::Pending => STATUS_PENDING,
            JobStatus::Claimed => STATUS_CLAIMED,
            JobStatus::Completed => STATUS_COMPLETED,
            JobStatus::Failed => STATUS_FAILED,
            JobStatus::Dead => STATUS_DEAD,
        }
    }

    pub(crate) fn from_database(status: String) -> Result<Self> {
        match status.as_str() {
            STATUS_PENDING => Ok(JobStatus::Pending),
            STATUS_CLAIMED => Ok(JobStatus::Claimed),
            STATUS_COMPLETED => Ok(JobStatus::Completed),
            STATUS_FAILED => Ok(JobStatus::Failed),
            STATUS_DEAD => Ok(JobStatus::Dead),
            _ => Err(SqliteqError::InvalidStatus(status)),
        }
    }
}

impl Display for JobStatus {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EnqueueOptions {
    pub priority: i32,
    pub max_retries: i32,
    pub timeout_s: i32,
    pub run_at: Option<String>,
}

impl Default for EnqueueOptions {
    fn default() -> Self {
        Self {
            priority: DEFAULT_PRIORITY,
            max_retries: DEFAULT_MAX_RETRIES,
            timeout_s: DEFAULT_TIMEOUT_SECONDS,
            run_at: None,
        }
    }
}

#[derive(Clone)]
pub struct Job {
    pub id: i64,
    pub queue: String,
    pub payload: Value,
    pub status: JobStatus,
    pub attempt: i32,
    pub created_at: String,
    pub claimed_by: Option<String>,
    pub error: Option<String>,
    pub(crate) core: Arc<Core>,
}

impl Debug for Job {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Job")
            .field("id", &self.id)
            .field("queue", &self.queue)
            .field("payload", &self.payload)
            .field("status", &self.status)
            .field("attempt", &self.attempt)
            .field("created_at", &self.created_at)
            .field("claimed_by", &self.claimed_by)
            .field("error", &self.error)
            .finish()
    }
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct QueueStats {
    pub queue: String,
    pub pending: i64,
    pub claimed: i64,
    pub completed: i64,
    pub failed: i64,
    pub dead: i64,
}

pub(crate) struct StoredJob {
    pub id: i64,
    pub queue: String,
    pub payload: String,
    pub status: String,
    pub attempt: i32,
    pub created_at: String,
    pub claimed_by: Option<String>,
    pub error: Option<String>,
}

impl StoredJob {
    pub(crate) fn into_job(self, core: Arc<Core>) -> Result<Job> {
        let payload = serde_json::from_str(&self.payload)?;
        let status = JobStatus::from_database(self.status)?;

        Ok(Job {
            id: self.id,
            queue: self.queue,
            payload,
            status,
            attempt: self.attempt,
            created_at: self.created_at,
            claimed_by: self.claimed_by,
            error: self.error,
            core,
        })
    }
}
