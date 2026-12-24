//! Deterministic per-core `!Send` mock doubles for `anydb_spi_proto`.

#![forbid(unsafe_code)]

pub mod conformance;
mod event;
mod module;

pub use anydb_mock_net::{MemDuplexConn, MemIdleSession};
pub use event::{MockEventEmit, MockEventTxnSink, MockTriggerRule};
pub use module::MockModule;
