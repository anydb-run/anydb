//! Deterministic per-core `!Send` mock doubles for `anydb_spi_proto`.

#![forbid(unsafe_code)]

pub mod conformance;
mod destroy;
mod event;
mod module;

pub use destroy::{DestroyOp, DestroyStep, MockDestroyHost};
pub use event::MockEventEmit;
pub use module::{MockModule, MockSession, MockStream};
