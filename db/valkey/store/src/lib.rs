//! Valkey 9 versioned container metadata and physical key layout.
//!
//! A container owns one meta key plus a contiguous versioned sub-key interval
//! for its data, secondary index, BCT bucket, counter and stream group rows.
//! Lazy GC only has to destroy `[V{ver}, V{ver + 1})`, so `DEL` stays O(1) in
//! the foreground regardless of container size.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;
mod key;
mod keyspace;
mod meta;
mod usage;

pub use error::{Error, Result};
pub use key::{KEY_HASH_LEN, SubTag, ValkeyType, key_hash8, meta_key, sub_key};
pub use keyspace::ValkeyKeyspace;
pub use meta::{ValkeyMeta, decode_meta, encode_meta};
pub use usage::{usage_cfg, usage_key};
