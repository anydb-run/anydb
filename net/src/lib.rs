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
mod mesh;
mod overlay;
mod server;
mod shutdown;
mod stream;
mod tls;

pub use buf::RecvBuf;
pub use cancel::{
  CANCEL_INBOX_CAP, CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq,
  MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, PID_CORE_BITS, PID_CORE_CNT, PID_CORE_MASK,
  PID_CORE_MAX, PID_CORE_SHIFT, PID_NODE_BITS, PID_NODE_MASK, PID_NODE_SHIFT, PID_SEQ_BITS,
  PID_SEQ_BROADCAST, PID_SEQ_MASK, PID_SEQ_SHIFT, constant_time_eq, derive_cancel_secret,
  encode_pid, is_local_pid, is_valid_session_pid, pid_core, pid_is_broadcast, pid_node_id,
  serve_cancel,
};
pub use client_tls::{TlsClientMode, client_config_builder, tls_connector};
pub use dial::{Endpoint, connect_tcp, connect_uds, dial};
pub use error::{Error, Result};
pub use framed::{
  DEFAULT_FLUSH_THRESHOLD, DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, FRAME_HEAD_MAX, Frame, FrameCfg,
  FrameCodec, FrameHead, FramedStream, IdleFramed, LenPacket, decode_be_u32,
};
pub use identity::SessionIdentityTable;
pub use idle::{
  IDLE_SLOT_META_BYTE, IdleConnPool, IdleResume, IdleSlot, IdleSweep, IdleTake, IdleWake,
};
pub use listener::{ListenerCfg, NetListener};
pub use mesh::CoreInbox;
pub use overlay::{OverlayReader, OverlayWriter};
pub use server::{
  CoreCfg, CoreHook, CoreServer, CoreStat, IdleSweepWaker, InlineFlush, classify_flush,
};
pub use shutdown::Shutdown;
pub use stream::{IdleTransport, IoStream, NetConn};
pub use tls::{
  DEFAULT_EVICT, TlsAcceptorSlot, TlsMode, TlsSource, TlsSourceTable, server_config_builder,
};
