//! Protocol-agnostic per-core TCP/UDS listeners, TLS/ALPN/SNI and million-connection idle pool.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod buf;
mod cancel;
mod error;
mod idle;
mod listener;
mod shutdown;
mod stream;
mod tls;

pub use buf::RecvBuf;
pub use cancel::{
  CANCEL_KEY_LEN, CancelHub, CancelKey, CancelPort, CancelRegistry, CancelReq, CancelRouter,
  CancelRx, CancelTx, MAX_CANCEL_SECRET_LEN, MIN_CANCEL_SECRET_LEN, derive_cancel_secret,
  serve_cancel,
};
pub use error::{Error, Result};
pub use idle::{
  DeepOverlay, IdleConnPool, IdleParkReq, IdleResume, IdleSlot, IdleSweep, IdleTake, IdleTls,
  IdleTlsMode, IdleWake, ResumedConn, unix_now_ms,
};
pub use listener::{ListenerCfg, NetListener, RawConn};
pub use shutdown::Shutdown;
pub use stream::{IdleTransport, IoStream, NetConn, is_ktls_close_notify};
pub use tls::{TlsAcceptorSlot, TlsMode, TlsSource};
