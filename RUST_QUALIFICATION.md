# Jackal Rust V3 qualification

Read [FINAL_ARCHITECTURE.md](FINAL_ARCHITECTURE.md) for the full integrated
retention, API, local client, migration, operational and acceptance contract.

Pinned Rust 1.92.0 / Cargo.lock. Dockerfile tests the Rust routine suite
before its release build. Local offline:
```
cargo test --locked --release -- --nocapture
cargo test --locked --release physical_production_cap_dense_stress -- --ignored --nocapture
cargo build --locked --release
cd jackal && python -m unittest -v test_collector_client.py
```
No changes to existing V2 live test. Data retrieval and continuous mode are
opt-in, all responses production_routable false. No actual orders or account
API. Do not reuse previous V2 test start/end after migration.
