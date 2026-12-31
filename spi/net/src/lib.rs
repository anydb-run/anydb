//! Per-core transport stream, frame codec, idle session, and TLS reload SPI contracts.
//!
//! Every trait in this crate is thread-per-core (`!Send`) and uses explicit
//! `impl Future` return types for static dispatch without `Arc`, `Mutex`,
//! `RwLock`, or `dyn`.

#![forbid(unsafe_code)]

mod error;
mod server;
mod session;
mod stream;
mod transport;

pub use error::{NetErr, NetResult};
pub use server::{
  HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RunOutcome, SpiResumedConn, SpiRunOutcome,
};
pub use session::{
  DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleTls, IdleTlsMode, ResumedConn,
};
pub use stream::RawConn;
pub use transport::{TransportMode, transport_mode_for};
