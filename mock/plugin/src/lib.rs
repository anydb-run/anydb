//! Deterministic single-core `!Send` mock doubles for `anydb_spi_plugin`.

#![forbid(unsafe_code)]

pub mod conformance;
mod host;
mod plugin;
mod registry;

pub use host::{MockPluginHost, SqlLogEntry};
pub use plugin::{MockPlugin, MockPluginFactory, MockScalarFn, MockSetFn};
pub use registry::MockPluginRegistry;
