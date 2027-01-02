//! Deterministic in-memory simulator and conformance suite for `anydb_spi_tenant`.

#![forbid(unsafe_code)]

mod adapter;
pub mod conformance;
mod plane;
mod plane_auth;
mod plane_spi;
mod token;

pub use adapter::MockEngineAdapter;
pub use plane::{GATE_CDC_HARD_CEILING_MS, GATE_CDC_TARGET_MS, MockEngineLookup, MockTenantPlane};
