//! Deterministic per-core `!Send` mock doubles for `anydb_spi_proto`.

#![forbid(unsafe_code)]

pub mod conformance;
mod event;
mod module;

pub use event::{MockEventEmit, MockEventTxnSink, MockTriggerErrorRecord, MockTriggerRule};
pub use module::MockModule;
