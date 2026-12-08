//! Valkey 9 `JSON.*` documents over indexed binary JSONB rows.
//!
//! Documents are stored through [`anydb_valkey_store::JsonBlobStore`] and
//! addressed by one RFC 9535 JSONPath engine. Reads stay zero-copy on
//! [`anydb_base::JsonbRef`]; writes replay the selected locations on one parsed
//! document and store the re-encoded binary form. The crate intentionally has
//! no legacy dot-path grammar and no dual return shapes.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod array;
mod command;
mod edit;
mod error;
mod eval;
mod extract;
mod number;
mod path;
mod reply;
mod store;
mod types;

pub use command::JsonEngine;
pub use error::{Error, Result};
pub use extract::extract_path_refs;
pub use path::{JsonPath, parse_path};
pub use reply::JsonResp;
pub use store::{JsonStore, parse_document};
pub use types::{GetCfg, MSetItem, SetCfg};
