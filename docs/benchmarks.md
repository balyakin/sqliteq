# Benchmarks

Run benchmarks locally with:

```bash
cargo run -p sqliteq-cli -- bench --db bench.db --markdown
cargo run -p sqliteq-cli -- bench wake-latency --db bench.db --jobs 10000 --markdown
cargo run -p sqliteq-cli -- bench idle-cpu --db bench.db --seconds 60 --markdown
cargo run -p sqliteq-cli -- bench throughput --db bench.db --jobs 100000 --markdown
```

Do not publish placeholder numbers. Any public benchmark result must include OS, CPU, SQLite version, filesystem,
journal mode, command, sample size, and raw output.
