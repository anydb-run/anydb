//! MariaDB 13 native diagnostics.
//!
//! The crate translates shared engine failures into the `errno` plus SQLSTATE
//! pair a MariaDB client expects, and owns the upstream error catalogue:
//!
//! - [`MariaDbErr`] is one `errmsg-utf8.txt` definition with its native number,
//!   SQLSTATE and English template.
//! - [`MariaDbDiag`] is a rendered `ERR` packet payload for drivers.
//! - [`render`] formats a template with typed [`MariaDbArg`] values.
//! - [`Error`] keeps the canonical engine failure used across the MariaDB
//!   protocol, parser, server, system-view, PSM and replication crates.
//!
//! The generated catalogue lives in three sorted table shards and three symbol
//! indexes so no source file exceeds 800 lines.

#![cfg_attr(docsrs, feature(doc_cfg))]
#![forbid(unsafe_code)]

mod diag;
mod error;
mod mariadb_err_gen;
mod template;

pub use diag::MariaDbDiag;
pub use error::{Error, Result};
pub use mariadb_err_gen::{MARIADB_ERR_CNT, MariaDbErr, err_iter, lookup_errno, lookup_symbol};
pub use template::{MariaDbArg, render};
