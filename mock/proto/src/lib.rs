//! Deterministic per-core `!Send` mock doubles for `anydb_spi_proto`.

#![forbid(unsafe_code)]

pub mod conformance;
mod destroy;
mod event;
mod module;

pub use anydb_mock_net::{MemDuplexConn, MemIdleSession};
pub use destroy::{DestroyOp, DestroyStep, MockDestroyHost};
pub use event::{MockEventEmit, MockEventTxnSink, MockProtoEventEmitter, MockTriggerRule};
pub use module::MockModule;
