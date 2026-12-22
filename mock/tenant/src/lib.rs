//! Deterministic in-memory simulator and conformance suite for `anydb_spi_tenant`.

#![forbid(unsafe_code)]

mod adapter;
pub mod conformance;
mod plane;
mod plane_spi;

pub use adapter::MockEngineAdapter;
pub use plane::{MockEngineLookup, MockTenantPlane};
