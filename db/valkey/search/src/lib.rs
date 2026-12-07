//! Valkey 9 `FT.*` full-text search over the shared GIN engine.
//!
//! Search reuses the protocol-neutral `mcut` + `lexf` tokenizer and the sharded
//! GIN posting lists instead of maintaining a second index format. Document
//! rows stay in the Valkey keyspace under versioned sub-keys.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod cfg;
mod error;

pub use cfg::{DOC_TABLE_ID, SearchCfg, SearchStore, document_vector, parse_query};
pub use error::{Error, Result};
