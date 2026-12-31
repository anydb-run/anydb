//! Pure Rust PostgreSQL v3 client over `db/pg/net`, `db/pg/proto` and
//! `scram_sha256`.

mod client;

pub use client::{ClientCfg, PgClient};
