//! MariaDB 13 native diagnostics.
//!
//! The crate translates shared engine failures into the `errno` plus SQLSTATE
//! pair a MariaDB client expects, and keeps already-mapped diagnostics intact.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod error;

pub use error::{Error, Result};
