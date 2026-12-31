//! Deterministic in-memory duplex stream and idle session doubles.
//!
//! All types are single-core (`!Send`), forbid `unsafe`, and use `hio_sync`
//! without locks or atomics.

#![forbid(unsafe_code)]

pub mod conformance;
mod duplex;
mod session;

pub use duplex::{MemDuplexConn, mem_duplex_pair, mem_duplex_pair_with_abort};
pub use session::MemIdleSession;
