//! Protocol-agnostic per-core TCP/UDS listeners, TLS/ALPN/SNI, framed channels,
//! shared dialing, session-identity interning and a million-connection idle pool.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod cancel;
mod dial;
mod error;
mod framed;
mod identity;
mod idle;
mod listener;
mod overlay;
mod server;
mod shutdown;
mod spi;
mod stream;
mod tls;

pub use cancel::{
  CANCEL_INBOX_CAP, CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq,
  MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, PID_CORE_BITS, PID_CORE_CNT, PID_CORE_MASK,
  PID_CORE_MAX, PID_CORE_SHIFT, PID_NODE_BITS, PID_NODE_MASK, PID_NODE_SHIFT, PID_SEQ_BITS,
  PID_SEQ_BROADCAST, PID_SEQ_MASK, PID_SEQ_SHIFT, constant_time_eq, derive_cancel_secret,
  encode_pid, is_local_pid, is_valid_session_pid, pid_core, pid_is_broadcast, pid_node_id,
  serve_cancel,
};
pub use dial::dial;
pub use error::{Error, Result};
pub use framed::{FrameCodec, FramedStream, IdleFramed};
pub use identity::SessionIdentityTable;
pub use idle::{IdleConnPool, IdleResume, IdleSlotHandle, IdleSweep, IdleTake};
pub use listener::NetListener;
pub use overlay::{OverlayReader, OverlayWriter};
pub use server::{
  CoreHook, CoreServer, IdleParkReq, ProtocolServerSpi, RawConn, ResumedConn, RunOutcome,
  SpiCoreServer,
};
pub use shutdown::Shutdown;
pub use spi::{CoreHookAdapter, RawFrame, SpiFrameCodec, TlsReloadAdapter};
pub use stream::{IdleTls, IdleTransport, NetConn, NetTcpStream, NetUdsStream};
pub use tls::TlsAcceptorSlot;
