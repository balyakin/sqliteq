use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use rusqlite::{Connection, Transaction};
use tokio::sync::broadcast;

use crate::error::Result;
use crate::queue::{restore_expired_jobs, Queue};
use crate::watcher::{self, WatcherHandle};

const BUSY_TIMEOUT_MS: u64 = 5_000;
const FALLBACK_POLL_SECONDS: u64 = 5;
const FOREIGN_KEYS_ON: &str = "ON";
const JOURNAL_MODE_WAL: &str = "WAL";
const MAINTENANCE_SECONDS: u64 = 30;
const SYNCHRONOUS_NORMAL: &str = "NORMAL";
const WAKE_CHANNEL_CAPACITY: usize = 256;
const WAL_AUTOCHECKPOINT: i64 = 1_000;

const INIT_SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS _sqliteq_jobs (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    queue       TEXT NOT NULL,
    payload     TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending',
    priority    INTEGER NOT NULL DEFAULT 0,
    created_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now')),
    updated_at  TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%f', 'now')),
    claimed_by  TEXT,
    claimed_at  TEXT,
    attempt     INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    timeout_s   INTEGER NOT NULL DEFAULT 300,
    run_at      TEXT,
    error       TEXT
);

CREATE INDEX IF NOT EXISTS idx_sqliteq_jobs_pending
    ON _sqliteq_jobs (queue, status, priority DESC, created_at ASC)
    WHERE status = 'pending';

CREATE INDEX IF NOT EXISTS idx_sqliteq_jobs_claimed
    ON _sqliteq_jobs (status, claimed_at)
    WHERE status = 'claimed';

CREATE INDEX IF NOT EXISTS idx_sqliteq_jobs_scheduled
    ON _sqliteq_jobs (status, run_at)
    WHERE status = 'pending' AND run_at IS NOT NULL;
"#;

#[derive(Clone, Debug)]
pub struct SqliteqOptions {
    pub busy_timeout_ms: u64,
    pub journal_mode: String,
    pub synchronous: String,
    pub wal_autocheckpoint: i64,
    pub foreign_keys: bool,
    pub fallback_poll_interval: Duration,
    pub maintenance_interval: Duration,
}

impl Default for SqliteqOptions {
    fn default() -> Self {
        Self {
            busy_timeout_ms: BUSY_TIMEOUT_MS,
            journal_mode: JOURNAL_MODE_WAL.to_owned(),
            synchronous: SYNCHRONOUS_NORMAL.to_owned(),
            wal_autocheckpoint: WAL_AUTOCHECKPOINT,
            foreign_keys: true,
            fallback_poll_interval: Duration::from_secs(FALLBACK_POLL_SECONDS),
            maintenance_interval: Duration::from_secs(MAINTENANCE_SECONDS),
        }
    }
}

pub(crate) struct Core {
    pub db_path: PathBuf,
    pub fallback_wakes: AtomicU64,
    pub options: SqliteqOptions,
    pub wake_tx: broadcast::Sender<()>,
    _watcher: WatcherHandle,
}

#[derive(Clone)]
pub struct Sqliteq {
    pub(crate) core: Arc<Core>,
}

impl Sqliteq {
    pub async fn open<P>(db_path: P) -> Result<Self>
    where
        P: AsRef<Path>,
    {
        Self::open_with_options(db_path, SqliteqOptions::default()).await
    }

    pub async fn open_with_options<P>(db_path: P, options: SqliteqOptions) -> Result<Self>
    where
        P: AsRef<Path>,
    {
        let db_path = normalize_database_path(db_path.as_ref())?;
        let connection = open_configured_connection(&db_path, &options)?;
        init_schema(&connection)?;
        drop(connection);

        let (wake_tx, _) = broadcast::channel(WAKE_CHANNEL_CAPACITY);
        let watcher = watcher::start_watcher(&db_path, wake_tx.clone())?;
        let core = Arc::new(Core {
            db_path,
            fallback_wakes: AtomicU64::new(0),
            options,
            wake_tx,
            _watcher: watcher,
        });

        start_maintenance(core.clone());

        Ok(Self { core })
    }

    pub fn connection(&self) -> Result<Connection> {
        open_configured_connection(&self.core.db_path, &self.core.options)
    }

    pub fn queue(&self, name: impl Into<String>) -> Queue {
        Queue::new(self.core.clone(), name.into())
    }

    pub fn fallback_wakes(&self) -> u64 {
        self.core
            .fallback_wakes
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub async fn init(&self) -> Result<()> {
        run_database(self.core.clone(), |connection| {
            init_schema(connection)?;
            Ok(())
        })
        .await
    }

    pub async fn transaction<T, F>(&self, function: F) -> Result<T>
    where
        F: FnOnce(&Transaction<'_>) -> Result<T>,
    {
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        let result = function(&transaction)?;
        transaction.commit()?;
        send_wake(&self.core);
        Ok(result)
    }
}

pub(crate) async fn run_database<T, F>(core: Arc<Core>, function: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce(&mut Connection) -> Result<T> + Send + 'static,
{
    let db_path = core.db_path.clone();
    let options = core.options.clone();
    let result = tokio::task::spawn_blocking(move || {
        let mut connection = open_configured_connection(&db_path, &options)?;
        function(&mut connection)
    })
    .await??;

    Ok(result)
}

pub(crate) fn open_configured_connection(
    db_path: &Path,
    options: &SqliteqOptions,
) -> Result<Connection> {
    let connection = Connection::open(db_path)?;
    connection.busy_timeout(Duration::from_millis(options.busy_timeout_ms))?;
    connection.pragma_update(None, "journal_mode", options.journal_mode.as_str())?;
    connection.pragma_update(None, "synchronous", options.synchronous.as_str())?;
    connection.pragma_update(None, "wal_autocheckpoint", options.wal_autocheckpoint)?;

    let foreign_keys = if options.foreign_keys {
        FOREIGN_KEYS_ON
    } else {
        "OFF"
    };

    connection.pragma_update(None, "foreign_keys", foreign_keys)?;

    Ok(connection)
}

pub(crate) fn init_schema(connection: &Connection) -> Result<()> {
    connection.execute_batch(INIT_SCHEMA_SQL)?;
    Ok(())
}

pub(crate) fn send_wake(core: &Core) {
    let _ = core.wake_tx.send(());
}

fn normalize_database_path(db_path: &Path) -> Result<PathBuf> {
    let absolute_path = if db_path.is_absolute() {
        db_path.to_path_buf()
    } else {
        std::env::current_dir()?.join(db_path)
    };

    if let Some(parent_path) = absolute_path.parent() {
        std::fs::create_dir_all(parent_path)?;
    }

    Ok(absolute_path)
}

fn start_maintenance(core: Arc<Core>) {
    let core_ref = Arc::downgrade(&core);
    let maintenance_interval = core.options.maintenance_interval;

    tokio::spawn(async move {
        let mut interval = tokio::time::interval(maintenance_interval);

        loop {
            interval.tick().await;

            let Some(core) = core_ref.upgrade() else {
                break;
            };

            let wake_core = core.clone();
            let result = run_database(core, |connection| restore_expired_jobs(connection)).await;

            if let Ok(expired_jobs) = result {
                if expired_jobs > 0 {
                    send_wake(&wake_core);
                }
            }
        }
    });
}
