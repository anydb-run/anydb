//! Pure Rust PostgreSQL v3 client over `db/pg/net` and `db/pg/proto`.

mod client;

pub use client::{ClientCfg, PgClient};
