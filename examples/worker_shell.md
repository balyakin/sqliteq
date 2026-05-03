# Shell Worker

```bash
cargo run -p sqliteq-cli -- --db app.db worker --queue emails -- ./examples/worker.sh
```

The command receives the JSON payload on stdin. Exit code `0` acknowledges the job; any non-zero exit code records
stderr as the job error and retries or dead-letters the job.
