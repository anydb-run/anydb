//! Logical replication SPI contracts.
//!
//! All async traits are per-core `!Send` and use RPITIT futures so concrete
//! reactors never pay thread-safety or boxing overhead on the hot path.

#![forbid(unsafe_code)]

mod error;
mod repl;

pub use error::{SqlErr, SqlResult};
pub use repl::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi,
  ReplicaTag,
};
