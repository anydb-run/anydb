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
mod tls;

pub use error::{NetErr, NetResult};
pub use server::{
  CoreHook, HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RunOutcome, SpiResumedConn,
  SpiRunOutcome,
};
pub use session::{
  DehydratedOverlay, IdleParkReq, IdleSessionSpi, IdleSlotMeta, IdleTls, IdleTlsMode, ResumedConn,
};
pub use stream::{AlignedByteStream, AsyncByteStream, FrameCodec, RawConn};
pub use tls::{TlsReloadWatcher, TlsSnapshot};
