//! Protocol-agnostic per-core TCP/UDS listeners, TLS/ALPN/SNI, framed channels,
//! shared dialing, session-identity interning and a million-connection idle pool.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod buf;
mod cancel;
mod client_tls;
mod dial;
mod error;
mod framed;
mod identity;
mod idle;
mod listener;
mod overlay;
mod server;
mod shutdown;
mod stream;
mod tls;

pub use buf::RecvBuf;
pub use cancel::{
  CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq,
  MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, derive_cancel_secret, serve_cancel,
};
pub use client_tls::{TlsClientMode, tls_connector};
pub use dial::{Endpoint, connect_tcp, connect_uds, dial};
pub use error::{Error, Result};
pub use framed::{
  DEFAULT_FLUSH_THRESHOLD, DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, FRAME_HEAD_MAX, Frame, FrameCfg,
  FrameCodec, FrameHead, FramedStream, IdleFramed,
};
pub use identity::SessionIdentityTable;
pub use idle::{
  IDLE_SLOT_META_BYTE, IdleConnPool, IdleResume, IdleSlot, IdleSweep, IdleTake, IdleWake,
};
pub use listener::{ListenerCfg, NetListener};
pub use overlay::{OverlayReader, OverlayWriter};
pub use server::{CoreCfg, CoreHook, CoreServer, CoreStat, IdleSweepWaker};
pub use shutdown::Shutdown;
pub use stream::{IdleTransport, IoStream, NetConn, is_ktls_close_notify};
pub use tls::{TlsAcceptorSlot, TlsMode, TlsSource};
