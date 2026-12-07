//! Valkey 9 `JSON.*` documents over binary JSONB rows.
//!
//! The module reuses `anydb_base` binary JSONB for storage and `sonic-rs` for
//! text validation and canonicalization. Path rows live in the Valkey keyspace
//! under the versioned sub-key layout.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod store;

pub use error::{Error, Result};
pub use store::{JsonStore, canonical_text, parse_document};
