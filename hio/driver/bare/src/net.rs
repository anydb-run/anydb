//! Network driver over the network completion ring.
//!
//! Socket handles are plain integer ids, so an unbound handle is `Send` and can
//! be produced on one core before being adopted on the loop that drives it. The
//! board receives open and close descriptors through the network submission
//! queue; the protocol layers above this crate keep the address and connection
//! state.

use alloc::vec::Vec;
use core::{
  future::Future,
  sync::atomic::{AtomicU64, Ordering},
};

use hio_trait::{Domain, IoResult, NetDriver, SockCfg, SockType};

use crate::{
  driver::{BareDriver, BareQueue, BareReq},
  error::{BareError, decode_status},
  future::BareDecodeFuture,
  op,
};

/// Source of socket ids shared by every driver in the image.
static SOCK_SEQ: AtomicU64 = AtomicU64::new(1);

/// A socket that no loop has adopted yet.
///
/// It is `Send` because the id owns nothing but the handle value; adopting it
/// is what binds it to one core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct BareUnboundSock {
  pub(crate) id: u64,
}

/// Socket handle owned by a driver.
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct BareSock {
  pub(crate) id: u64,
}

/// Managed buffer pool description.
///
/// The pool publishes its geometry; a protocol layer allocates the matching
/// [`Vec<u8>`] block and hands it back through the normal buffer contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BareBufPool {
  buf_cap: u16,
  buf_len: u32,
}

impl BareBufPool {
  /// Number of buffers the pool was configured to hold.
  #[inline]
  pub const fn buf_cap(&self) -> u16 {
    self.buf_cap
  }

  /// Byte length of one buffer.
  #[inline]
  pub const fn buf_len(&self) -> u32 {
    self.buf_len
  }
}

/// Packs the address family, transport kind and socket options.
fn sock_flag(domain: Domain, ty: SockType, cfg: &SockCfg) -> u16 {
  let mut flag = 0u16;
  if matches!(domain, Domain::V6) {
    flag |= op::SOCK_V6;
  }
  if matches!(ty, SockType::Dgram) {
    flag |= op::SOCK_DGRAM;
  }
  if cfg.reuse_addr {
    flag |= op::SOCK_REUSE_ADDR;
  }
  if cfg.reuse_port {
    flag |= op::SOCK_REUSE_PORT;
  }
  if cfg.nodelay {
    flag |= op::SOCK_NODELAY;
  }
  if cfg.dont_frag {
    flag |= op::SOCK_DONT_FRAG;
  }
  if let Some(v6_only) = cfg.v6_only {
    flag |= op::SOCK_V6_ONLY_SET;
    if v6_only {
      flag |= op::SOCK_V6_ONLY;
    }
  }
  flag
}

impl NetDriver for BareDriver {
  type UnboundSock = BareUnboundSock;
  type Sock = BareSock;
  type BufPool = BareBufPool;
  type ManagedBuf = Vec<u8>;

  /// Opens a socket by a fire-and-forget control descriptor.
  ///
  /// The control descriptor posts no completion, so an open failure cannot be
  /// reported here: it surfaces at the first IO completion on the socket.
  fn sock_open(&self, domain: Domain, ty: SockType, cfg: &SockCfg) -> IoResult<Self::UnboundSock> {
    let id = SOCK_SEQ.fetch_add(1, Ordering::Relaxed);
    let req = BareReq {
      op: op::SOCK_OPEN,
      flag: sock_flag(domain, ty, cfg),
      handle: id,
      arg0: cfg.snd_buf.unwrap_or(0) as u64,
      arg1: cfg.rcv_buf.unwrap_or(0) as u64,
      ..BareReq::default()
    };
    self.submit_ctrl(BareQueue::Net, req);
    Ok(BareUnboundSock { id })
  }

  #[inline]
  fn sock_adopt(&self, unbound: Self::UnboundSock) -> IoResult<Self::Sock> {
    Ok(BareSock { id: unbound.id })
  }

  fn buf_pool_new(&self, buf_cap: u16, buf_len: u32) -> IoResult<Self::BufPool> {
    if buf_cap == 0 || buf_len == 0 {
      return Err(BareError::FieldOverflow.into());
    }
    Ok(BareBufPool { buf_cap, buf_len })
  }

  fn sock_close<'a>(&'a self, sock: Self::Sock) -> impl Future<Output = IoResult<()>> + use<'a> {
    let req = BareReq {
      op: op::SOCK_CLOSE,
      handle: sock.id,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Net, req, decode_status, None)
  }

  /// Queues a fire-and-forget close for a socket no wrapper will await.
  ///
  /// The control descriptor owns no completion slot, so a destructor can call
  /// this without checking the slot table.
  fn sock_drop(&self, sock: Self::Sock) {
    let req = BareReq {
      op: op::SOCK_CLOSE,
      handle: sock.id,
      ..BareReq::default()
    };
    self.submit_ctrl(BareQueue::Net, req);
  }
}
