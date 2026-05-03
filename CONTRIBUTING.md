# Contributing

## Local Setup

```bash
cargo test
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
```

Keep changes small and include a focused test for queue behavior. Benchmarks must report real local measurements and
must include the command used to produce them.
