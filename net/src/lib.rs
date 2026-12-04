//! Protocol-agnostic per-core TCP/UDS listeners, TLS/ALPN/SNI and million-connection idle pool.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod buf;
mod cancel;
mod error;
mod idle;
mod listener;
mod server;
mod shutdown;
mod stream;
mod tls;

pub use anydb_engine_spi::{IdleParkReq, IdleTls, IdleTlsMode, RawConn, ResumedConn};
pub use buf::RecvBuf;
pub use cancel::{
  CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq, CancelRouter,
  CancelRx, CancelTx, MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, derive_cancel_secret,
  serve_cancel,
};
pub use error::{Error, Result};
pub use idle::{
  DeepOverlay, IDLE_SLOT_META_BYTE, IDLE_SLOT_META_LIMIT_BYTE, IdleConnPool, IdleResume, IdleSlot,
  IdleSweep, IdleTake, IdleWake, unix_now_ms,
};
pub use listener::{ListenerCfg, NetListener};
pub use server::{CoreCfg, CoreHook, CoreServer, CoreStat, NoHook};
pub use shutdown::Shutdown;
pub use stream::{IdleTransport, IoStream, NetConn, is_ktls_close_notify};
pub use tls::{TlsAcceptorSlot, TlsMode, TlsSource};
