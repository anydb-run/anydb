//! Unary, binary, comparison, temporal, interval and cast semantics.
//!
//! Each submodule owns one operator family; the crate entry points are
//! re-exported here so callers keep a single stable path.

mod arith;
mod bit;
mod cast;
mod cmp;
mod common;
mod interval;
mod net_addr;
mod temporal;

pub(crate) use arith::*;
pub(crate) use cast::*;
pub(crate) use cmp::*;
pub use cmp::{row_cmp_equal, row_cmp_step};
pub(crate) use common::*;
pub(crate) use interval::*;
pub(crate) use net_addr::*;
pub(crate) use temporal::*;
