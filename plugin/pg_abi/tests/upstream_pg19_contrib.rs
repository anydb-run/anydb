//! Live `dlopen` verification against real PostgreSQL 19 `contrib` C extensions.
//!
//! The build script compiles `ltree`, `citext`, `isn`, `earthdistance`, `uuid-ossp`,
//! `btree_gin`, and `pg_stat_statements` from the mirrored upstream sources against a local
//! PostgreSQL 19 server include tree. These tests load those unmodified `.so` files through
//! [`PgAbiHost`], run their real installation scripts through a small SQL host, and drive
//! exported V1 functions, type registration, GUCs, `varlena`/TOAST helpers, `pq_*` binary I/O,
//! set-returning `FuncCallContext` callbacks, SPI subqueries, and the `palloc`/`MemoryContext`
//! allocation/reset/delete lifecycle without stubbing the C implementation.
//!
//! The upstream build is never silent: when the build script found both the mirrored contrib
//! tree and PG 19 headers, every expected `.so` must exist and load, otherwise the tests fail.

pub mod fixture_path;

#[path = "upstream_pg19_contrib/common.rs"]
mod common;
#[path = "upstream_pg19_contrib/fixture.rs"]
mod fixture;
#[path = "upstream_pg19_contrib/ltree.rs"]
mod ltree;
#[path = "upstream_pg19_contrib/misc.rs"]
mod misc;
#[path = "upstream_pg19_contrib/text.rs"]
mod text;
