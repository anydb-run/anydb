//! TCP socket, listener and stream layer bound to the active platform driver.

pub use hio_net::DEFAULT_BACKLOG;
pub use hio_tcp::TcpError;
#[cfg(not(target_os = "none"))]
use hio_trait::IoResult;

#[cfg(not(target_os = "none"))]
use crate::net::ToSockAddr;
use crate::rt::PlatDriver;
#[cfg(not(target_os = "none"))]
use crate::rt::current_net_core;
#[cfg(all(feature = "dns", not(target_os = "none")))]
use crate::rt::current_resolver;

/// Platform-specialized linear TCP socket.
pub type TcpSock = hio_tcp::TcpSock<PlatDriver>;

/// Platform-specialized bound TCP socket awaiting `listen` or `connect`.
pub type BoundTcpSock = hio_tcp::BoundTcpSock<PlatDriver>;

/// Platform-specialized TCP listener.
pub type TcpListener = hio_tcp::TcpListener<PlatDriver>;

/// Platform-specialized TCP stream.
pub type TcpStream = hio_tcp::TcpStream<PlatDriver>;

/// Driver and registered socket returned after dismantling a TCP stream.
pub type RawSockParts = hio_tcp::RawSockParts<PlatDriver>;

/// Platform-specialized owning read half of a [`TcpStream`].
pub type OwnedReadHalf = hio_tcp::OwnedReadHalf<PlatDriver>;

/// Platform-specialized owning write half of a [`TcpStream`].
pub type OwnedWriteHalf = hio_tcp::OwnedWriteHalf<PlatDriver>;

/// Borrowed read half of a [`TcpStream`].
pub type ReadHalf<'a> = hio_tcp::ReadHalf<'a, PlatDriver>;

/// Borrowed write half of a [`TcpStream`].
pub type WriteHalf<'a> = hio_tcp::WriteHalf<'a, PlatDriver>;

/// Cross-core accept route serving one shared listener queue.
pub type AcceptRoute = hio_tcp::AcceptRoute<PlatDriver>;

/// Shared listener paired with its cross-core accept route.
pub type SharedListener = hio_tcp::SharedListener<PlatDriver>;

/// Error returning the two halves of different streams on a failed reunite.
pub type ReuniteError = hio_net::ReuniteError<OwnedReadHalf, OwnedWriteHalf>;

/// Binds a listener on the active runtime's network core.
#[cfg(not(target_os = "none"))]
#[inline]
pub fn listen(addr: impl ToSockAddr) -> IoResult<TcpListener> {
  TcpListener::bind(current_net_core(), addr)
}

/// Binds a listener with address reuse on the active runtime's network core.
#[cfg(not(target_os = "none"))]
#[inline]
pub fn listen_reused(addr: impl ToSockAddr) -> IoResult<TcpListener> {
  TcpListener::bind_reused(current_net_core(), addr)
}

/// Connects to a numeric address on the active runtime's network core.
#[cfg(not(target_os = "none"))]
#[inline]
pub async fn connect(addr: impl ToSockAddr) -> IoResult<TcpStream> {
  TcpStream::connect(current_net_core(), addr).await
}

/// Resolves `host` and connects with Happy Eyeballs v2 on the active runtime.
///
/// An IP literal dials directly. A name is resolved for both families, the
/// answers are interleaved, and every address is raced with one stagger timer,
/// so a broken family or a dead address costs a fraction of a round trip.
#[cfg(all(feature = "dns", not(target_os = "none")))]
pub async fn connect_host(host: &str, port: u16) -> IoResult<TcpStream> {
  use std::net::{IpAddr, SocketAddr};

  use hio_dns::connect_happy_with;

  let core = current_net_core();
  if let Ok(ip) = host.parse::<IpAddr>() {
    return TcpStream::connect(core, SocketAddr::new(ip, port)).await;
  }
  let resolver = current_resolver();
  let racer_core = core.clone();
  let (tcp, _peer) = connect_happy_with(&resolver, host, port, move |addr| {
    let core = racer_core.clone();
    async move { TcpStream::connect(core, addr).await }
  })
  .await?;
  Ok(tcp)
}
