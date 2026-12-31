//! Connection setup helpers for the TCP stream and socket builders.

use core::iter::once;
use std::net::SocketAddr;

use hio_net::{NetCore, NetError, OwnedSock};
use hio_trait::{BufResult, Domain, IoBuf, IoError, IoResult, SockCfg, SockType, TcpDriver};

use crate::error::TcpError;

/// Opens and adopts one fresh stream handle of `domain`.
pub(crate) fn open_stream<D: TcpDriver>(
  core: &NetCore<D>,
  domain: Domain,
  cfg: &SockCfg,
) -> IoResult<D::Sock> {
  core
    .open_unbound(domain, SockType::Stream, cfg)?
    .adopt(core.driver())
}

/// Connects `sock` to `addr`, closing the handle when the connect fails.
pub(crate) async fn connect_sock<D: TcpDriver>(
  core: &NetCore<D>,
  sock: D::Sock,
  addr: SocketAddr,
) -> IoResult<D::Sock> {
  // The owned wrapper closes the handle on a failed connect and when the caller
  // cancels this future mid-await, so no early return can leak a descriptor.
  let owned = OwnedSock::new(core.clone(), sock);
  core.driver().tcp_connect(owned.sock(), addr).await?;
  Ok(owned.into_parts().1)
}

/// Connects `sock` to `addr` and sends `init`, closing on failure.
pub(crate) async fn connect_with_sock<D: TcpDriver, B: IoBuf>(
  core: &NetCore<D>,
  sock: D::Sock,
  addr: SocketAddr,
  init: B,
) -> BufResult<(D::Sock, usize), B> {
  // A failed or cancelled attempt closes the handle through the owned wrapper
  // while the caller's payload still comes back unchanged.
  let owned = OwnedSock::new(core.clone(), sock);
  let (res, buf) = core
    .driver()
    .tcp_connect_with(owned.sock(), addr, init)
    .await;
  match res {
    Ok(sent) => (Ok((owned.into_parts().1, sent)), buf),
    Err(err) => (Err(err), buf),
  }
}

/// Picks the first candidate of `addr_li` that matches `domain`.
///
/// `None` accepts every family; [`TcpSock`](crate::TcpSock) passes its
/// configured domain. A non-empty source where no address belongs to `domain`
/// reports [`TcpError::DomainMismatch`]; only an empty source reports
/// [`TcpError::NoAddr`]. The first candidate and the remaining iterator are
/// separated exactly once.
pub(crate) fn candidates(
  addr_li: impl Iterator<Item = SocketAddr>,
  domain: Option<Domain>,
) -> Result<(SocketAddr, impl Iterator<Item = SocketAddr>), TcpError> {
  let mut li = DomainCand {
    inner: addr_li,
    domain,
    seen: false,
  };
  let Some(first) = li.next() else {
    return Err(if li.seen {
      TcpError::DomainMismatch
    } else {
      TcpError::NoAddr
    });
  };
  Ok((first, li))
}

/// Iterator over the candidates that belong to `domain`.
struct DomainCand<I> {
  /// Address source.
  inner: I,
  /// Required family, or `None` to accept every family.
  domain: Option<Domain>,
  /// Whether the source produced any address at all.
  seen: bool,
}

impl<I: Iterator<Item = SocketAddr>> Iterator for DomainCand<I> {
  type Item = SocketAddr;

  fn next(&mut self) -> Option<SocketAddr> {
    for addr in self.inner.by_ref() {
      self.seen = true;
      if self
        .domain
        .is_none_or(|domain| Domain::from_addr(addr) == domain)
      {
        return Some(addr);
      }
    }
    None
  }
}

/// Tries each candidate in order, connecting and sending `init` as the first
/// payload while returning `init` on every path.
pub(crate) async fn connect_any_with<D: TcpDriver, B: IoBuf>(
  core: &NetCore<D>,
  opt: &SockCfg,
  first: SocketAddr,
  rest: impl Iterator<Item = SocketAddr>,
  mut init: B,
) -> BufResult<(D::Sock, usize), B> {
  let mut last = IoError::from(NetError::EmptyAddr);
  for addr in once(first).chain(rest) {
    let sock = match open_stream(core, Domain::from_addr(addr), opt) {
      Ok(sock) => sock,
      Err(err) => {
        last = err;
        continue;
      }
    };
    let (res, back) = connect_with_sock(core, sock, addr, init).await;
    init = back;
    match res {
      Ok(pair) => return (Ok(pair), init),
      Err(err) => last = err,
    }
  }
  (Err(last), init)
}

/// Connects to the first reachable candidate without a first payload.
///
/// # Errors
///
/// Returns the last connect failure.
pub(crate) async fn connect_first<D: TcpDriver>(
  core: &NetCore<D>,
  opt: &SockCfg,
  first: SocketAddr,
  rest: impl Iterator<Item = SocketAddr>,
) -> IoResult<D::Sock> {
  let mut last = IoError::from(NetError::EmptyAddr);
  for addr in once(first).chain(rest) {
    let sock = match open_stream(core, Domain::from_addr(addr), opt) {
      Ok(sock) => sock,
      Err(err) => {
        last = err;
        continue;
      }
    };
    match connect_sock(core, sock, addr).await {
      Ok(sock) => return Ok(sock),
      Err(err) => last = err,
    }
  }
  Err(last)
}
