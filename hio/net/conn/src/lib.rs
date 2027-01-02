//! Protocol-agnostic per-core framed connection, TLS, idle dehydration pool,
//! and core-server driver for `hio`.

#![forbid(unsafe_code)]

mod buf;
mod dial;
mod driver;
mod error;
mod framed;
mod idle;
mod listener;
#[cfg(feature = "mesh")]
mod mesh;
mod overlay;
mod picker;
mod server;
mod shutdown;
mod stream;
#[cfg(feature = "tls")]
mod tls;

#[cfg(feature = "uds")]
pub use self::dial::connect_uds;
#[cfg(feature = "mesh")]
pub use self::mesh::CoreInbox;
#[cfg(feature = "tls")]
pub use self::tls::{TlsAcceptorSlot, TlsMode, TlsSource, TlsSourceTable, table_from};
pub use self::{
  buf::RecvBuf,
  dial::{Endpoint, connect_tcp, connect_tcp_with_picker, dial},
  driver::ConnDriver,
  error::{Error, Result},
  framed::{
    DEFAULT_FLUSH_THRESHOLD, DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, FRAME_HEAD_MAX, Frame,
    FrameCfg, FrameCodec, FrameHead, FramedStream, IdleFramed, LenPacket, decode_be_u32,
  },
  idle::{
    IDLE_SLOT_META_BYTE, IdleConnPool, IdleParkReq, IdleResume, IdleSession, IdleSlot,
    IdleSlotHandle, IdleSlotObserver, IdleSweep, IdleTake, IdleWake, ResumedConn,
  },
  listener::{ListenerCfg, NetListener},
  overlay::{DehydratedOverlay, OverlayReader, OverlayWriter},
  picker::{DialContext, DialOutcome, NoopSourcePicker, SourceIpPickerSpi},
  server::{
    BACKGROUND_GROUP, CancelMsg, CoreCfg, CoreHook, CoreServer, CoreStat, CoreStatZeroGuard,
    HandshakeOutcome, IdleSweepWaker, InlineAfter, InlineFlush, InlineOutcome, OLTP_GROUP,
    ProtocolServer, RunOutcome, classify_flush, classify_handled, install_default_share,
  },
  shutdown::Shutdown,
  stream::{
    DefaultUserTls, IdleTls, IdleTlsMode, IdleTlsState, IdleTransport, IoStream, ManagedFrameRead,
    NetConn, RawConn,
  },
};
