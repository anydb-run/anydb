//! Pure Rust PostgreSQL v3 client over `pg/net` and `pg/proto`.

mod client;
mod reader;

pub use client::{ClientCfg, HashPage, PgClient};
