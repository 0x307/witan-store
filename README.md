# witan-store

Part of the [Hx4 Open-Source Primitives](https://0x307.com/crates), memory-safe Rust and WebAssembly cryptography built by 0x307.

Transactional storage. The store keeps an opaque checkpoint and ordered byte records. A commit compares the expected revision and atomically updates both. Installation of a snapshot requires an empty destination.

The default memory backend is volatile. Enable the optional `sqlite` feature for persistent local storage with bundled SQLite. Keep the database on a volume that honors SQLite locking and synchronous writes. The application owns ledger data formats and proof verification.

Run `cargo test --all-features`.