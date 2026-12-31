//! Static `hio_conn` assembly bound to the active platform driver.

#[cfg(feature = "signal")]
use core::result::Result as CoreResult;
#[cfg(feature = "uds")]
use std::path::Path;
#[cfg(feature = "signal")]
use std::rc::Rc;

/// Platform-specialized core hook trait.
pub use hio_conn::CoreHook;
#[cfg(feature = "mesh")]
pub use hio_conn::CoreInbox;
/// Platform-specialized protocol server trait.
pub use hio_conn::ProtocolServer;
pub use hio_conn::{
  CancelMsg, ConnDriver, CoreCfg, CoreStat, CoreStatZeroGuard, DEFAULT_FLUSH_THRESHOLD,
  DEFAULT_MAX_FRAME, DEFAULT_READ_CHUNK, DehydratedOverlay, DialContext, DialOutcome, Endpoint,
  Error, FRAME_HEAD_MAX, Frame, FrameCfg, FrameCodec, FrameHead, FramedStream, HandshakeOutcome,
  IDLE_SLOT_META_BYTE, IdleSession, IdleSlot, IdleSlotHandle, IdleSlotObserver, IdleSweepWaker,
  IdleTls, IdleTlsMode, IdleWake, InlineAfter, InlineFlush, InlineOutcome, LenPacket, ListenerCfg,
  ManagedFrameRead, NoopSourcePicker, OverlayReader, OverlayWriter, RecvBuf, Result, Shutdown,
  SourceIpPickerSpi, classify_flush, classify_handled, decode_be_u32,
};
#[cfg(feature = "tls")]
pub use hio_conn::{TlsAcceptorSlot, TlsMode, TlsSource, TlsSourceTable, table_from};
#[cfg(feature = "signal")]
use hio_signal::SignalError;

#[cfg(feature = "signal")]
use crate::rt::try_current_driver;
use crate::{
  net::ToSockAddr,
  rt::{PlatDriver, current_net_core, current_resolver},
};

/// Platform-specialized raw accepted connection.
pub type RawConn = hio_conn::RawConn<PlatDriver>;

/// Platform-specialized multiplexed TCP/UDS/TLS stream.
pub type IoStream = hio_conn::IoStream<PlatDriver>;

/// Platform-specialized dehydrated TCP + TLS transport.
pub type IdleTransport = hio_conn::IdleTransport<PlatDriver>;

/// Platform-specialized accepted network connection with peer/SNI/ALPN metadata.
pub type NetConn = hio_conn::NetConn<PlatDriver>;

/// Platform-specialized dehydrated framed channel.
pub type IdleFramed = hio_conn::IdleFramed<PlatDriver>;

/// Platform-specialized per-core TCP/UDS listener.
pub type NetListener = hio_conn::NetListener<PlatDriver>;

/// Platform-specialized park request.
pub type IdleParkReq<S> = hio_conn::IdleParkReq<PlatDriver, S>;

/// Platform-specialized resumed idle connection.
pub type ResumedConn<S> = hio_conn::ResumedConn<PlatDriver, S>;

/// Platform-specialized idle take outcome.
pub type IdleTake<S> = hio_conn::IdleTake<PlatDriver, S>;

/// Platform-specialized idle resume outcome.
pub type IdleResume<S> = hio_conn::IdleResume<PlatDriver, S>;

/// Platform-specialized idle sweep outcome.
pub type IdleSweep<S> = hio_conn::IdleSweep<PlatDriver, S>;

/// Platform-specialized three-tier idle connection pool.
pub type IdleConnPool<S> = hio_conn::IdleConnPool<PlatDriver, S>;

/// Platform-specialized active session run outcome.
pub type RunOutcome<I> = hio_conn::RunOutcome<PlatDriver, I>;

/// Platform-specialized generic core server driver.
pub type CoreServer<H, K> = hio_conn::CoreServer<PlatDriver, H, K>;

/// Binds a TCP listener on the active runtime's network core.
///
/// # Errors
///
/// Returns address resolution or socket bind/listen errors.
pub fn bind_tcp(addr: impl ToSockAddr, cfg: ListenerCfg) -> Result<NetListener> {
  NetListener::bind_tcp(current_net_core(), addr, cfg)
}

/// Binds a Unix domain socket listener on the active runtime's network core.
///
/// # Errors
///
/// Returns socket bind or listen errors.
#[cfg(feature = "uds")]
pub fn bind_uds(path: impl AsRef<Path>, cfg: ListenerCfg) -> Result<NetListener> {
  NetListener::bind_uds(current_net_core(), path, cfg)
}

/// Dials any supported endpoint into a framed channel on the active runtime.
///
/// # Errors
///
/// Returns DNS, connect, or socket option failures.
pub async fn dial<C: FrameCodec>(
  endpoint: Endpoint<'_>,
  cfg: FrameCfg,
) -> Result<FramedStream<IoStream, C>> {
  let resolver = current_resolver();
  hio_conn::dial(current_net_core(), &resolver, endpoint, cfg).await
}

/// Dials a host or IP with `TCP_NODELAY` on the active runtime.
///
/// # Errors
///
/// Returns DNS, connect, or socket option failures.
pub async fn connect_tcp(host: &str, port: u16) -> Result<IoStream> {
  let resolver = current_resolver();
  hio_conn::connect_tcp(current_net_core(), &resolver, host, port).await
}

/// Dials a Unix domain socket on the active runtime.
///
/// # Errors
///
/// Returns connect failures.
#[cfg(feature = "uds")]
pub async fn connect_uds(path: impl AsRef<Path>) -> Result<IoStream> {
  hio_conn::connect_uds(current_net_core(), path).await
}

/// Arms `SIGINT`/`SIGTERM` on `stop` using the active runtime driver.
///
/// # Errors
///
/// Returns [`SignalError::NoRuntime`] if no driver is entered on this thread.
#[cfg(feature = "signal")]
pub fn arm_shutdown(stop: &Shutdown) -> CoreResult<(), SignalError> {
  let driver = try_current_driver().ok_or(SignalError::NoRuntime)?;
  stop.arm_with(driver)
}

/// Arms `SIGHUP` certificate reload on `slot` using the active runtime driver.
///
/// # Errors
///
/// Returns [`Error::Signal`] if no driver is entered on this thread or watch arming fails.
#[cfg(all(feature = "tls", feature = "signal"))]
pub fn arm_tls_reload(slot: &TlsAcceptorSlot) -> Result<()> {
  let driver = try_current_driver().ok_or(Error::Signal(SignalError::NoRuntime))?;
  slot.arm_reload_on(Rc::clone(&driver))
}
