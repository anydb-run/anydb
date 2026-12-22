//! Deterministic in-memory duplex stream, TLS watcher, idle session, and drain hook doubles.
//!
//! All types are single-core (`!Send`), forbid `unsafe`, and use `hio_sync`
//! and `hio_buf::AlignedBuf` without locks or atomics.

#![forbid(unsafe_code)]

pub mod conformance;
mod duplex;
mod hook;
mod session;
mod tls;

pub use duplex::{MemDuplexConn, mem_duplex_pair, mem_duplex_pair_with_abort};
pub use hook::{HookEvent, MemCoreHook};
pub use session::MemIdleSession;
pub use tls::MemTlsWatcher;
