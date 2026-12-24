//! Deterministic in-memory `!Send` mock implementations for `anydb_spi_sql`.

#![forbid(unsafe_code)]

pub mod conformance;
mod repl;

pub use repl::{MockFrame, MockReplSink, MockReplSource, OwnedMutation};
