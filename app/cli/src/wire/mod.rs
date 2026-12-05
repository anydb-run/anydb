//! Pure Rust PostgreSQL v3 client over `db/pg/net` and `db/pg/proto`.

mod client;
mod reader;

pub use client::{ClientCfg, HashPage, PgClient};
