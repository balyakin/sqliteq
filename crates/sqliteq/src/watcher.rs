use std::path::{Path, PathBuf};

use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use tokio::sync::broadcast;
use tracing::debug;

use crate::error::Result;

pub(crate) struct WatcherHandle {
    _watcher: RecommendedWatcher,
}

pub(crate) fn start_watcher(
    db_path: &Path,
    wake_tx: broadcast::Sender<()>,
) -> Result<WatcherHandle> {
    let db_path = db_path.to_path_buf();
    let wal_path = get_sidecar_path(&db_path, "-wal");
    let shm_path = get_sidecar_path(&db_path, "-shm");
    let parent_path = db_path
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();
    let watched_db_path = db_path.clone();
    let watched_wal_path = wal_path.clone();
    let watched_shm_path = shm_path.clone();

    let mut watcher = notify::recommended_watcher(move |event_result: notify::Result<Event>| {
        let Ok(event) = event_result else {
            return;
        };

        if !is_wake_event(&event.kind) {
            return;
        }

        let relevant_event = event.paths.iter().any(|path| {
            is_relevant_path(path, &watched_db_path, &watched_wal_path, &watched_shm_path)
        });

        if relevant_event {
            let _ = wake_tx.send(());
        }
    })?;

    watcher.watch(&db_path, RecursiveMode::NonRecursive)?;
    watcher.watch(&parent_path, RecursiveMode::NonRecursive)?;

    if wal_path.exists() {
        watcher.watch(&wal_path, RecursiveMode::NonRecursive)?;
    }

    if shm_path.exists() {
        watcher.watch(&shm_path, RecursiveMode::NonRecursive)?;
    }

    debug!(db_path = %db_path.display(), "sqliteq watcher started");

    Ok(WatcherHandle { _watcher: watcher })
}

fn get_sidecar_path(db_path: &Path, suffix: &str) -> PathBuf {
    let path = format!("{}{}", db_path.as_os_str().to_string_lossy(), suffix);
    PathBuf::from(path)
}

fn is_wake_event(event_kind: &EventKind) -> bool {
    matches!(
        event_kind,
        EventKind::Any | EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
    )
}

fn is_relevant_path(path: &Path, db_path: &Path, wal_path: &Path, shm_path: &Path) -> bool {
    if path == db_path || path == wal_path || path == shm_path {
        return true;
    }

    let path_name = path.file_name();
    let db_name = db_path.file_name();
    let wal_name = wal_path.file_name();
    let shm_name = shm_path.file_name();

    path_name == db_name || path_name == wal_name || path_name == shm_name
}
