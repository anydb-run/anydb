//! Protocol-agnostic per-core TCP/UDS listeners, TLS/ALPN/SNI, framed channels,
//! session-identity interning and a million-connection idle pool.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod cancel;
mod framed;
mod identity;
mod idle;
mod listener;
mod server;
mod stream;
mod tls;

#[cfg(target_os = "linux")]
pub(crate) type PlatDriver = hio_linux::LinuxDriver;
#[cfg(target_os = "macos")]
pub(crate) type PlatDriver = hio_mac::MacDriver;
#[cfg(target_os = "windows")]
pub(crate) type PlatDriver = hio_win::WinDriver;

pub(crate) type NetCore = hio_net::NetCore<PlatDriver>;
pub(crate) type TcpStream = hio_tcp::TcpStream<PlatDriver>;
pub(crate) type UnixStream = hio_uds::UnixStream<PlatDriver>;

pub use cancel::{
  CANCEL_INBOX_CAP, CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq,
  MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, PID_CORE_BITS, PID_CORE_CNT, PID_CORE_MASK,
  PID_CORE_MAX, PID_CORE_SHIFT, PID_NODE_BITS, PID_NODE_MASK, PID_NODE_SHIFT, PID_SEQ_BITS,
  PID_SEQ_BROADCAST, PID_SEQ_MASK, PID_SEQ_SHIFT, constant_time_eq, derive_cancel_secret,
  encode_pid, is_local_pid, is_valid_session_pid, pid_core, pid_is_broadcast, pid_node_id,
  serve_cancel,
};
pub use framed::{FrameCodec, FramedStream, IdleFramed};
pub use hio_conn::{Error, OverlayReader, OverlayWriter, Result, Shutdown};
pub use identity::SessionIdentityTable;
pub use idle::{IdleConnPool, IdleResume, IdleSlotHandle, IdleSweep, IdleTake};
pub use listener::NetListener;
pub use server::{CoreHook, CoreServer, IdleParkReq, RawConn, ResumedConn, SpiTlsConv};
pub use stream::{IdleTls, IdleTransport, NetConn, NetTcpStream, NetUdsStream};
pub use tls::TlsAcceptorSlot;
