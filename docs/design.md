# Design

`sqliteq` stores jobs in `_sqliteq_jobs` and creates the schema lazily on first open. Enqueue is a plain SQLite insert,
so users can place it in the same transaction as their business data.

Workers claim jobs with one atomic statement:

```sql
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
RETURNING *;
```

SQLite serializes writes, so concurrent workers cannot claim the same job. The watcher layer wakes sleepers when the
database, WAL, SHM, or parent directory changes. A fallback wake exists only as a safety net for unusual filesystems.
