//! Shared UDP datagram batching, GSO prefix planning, and buffer recycling.

use std::{cell::RefCell, collections::VecDeque, mem, net::SocketAddr, rc::Rc};

use hio_trait::{ErrorKind, UdpDriver};
use hio_udp::{BATCH_CAP, SegSize, UdpError, UdpSock};

/// Upper bound on recycled datagram buffers retained by one endpoint.
pub const POOL_CAP: usize = BATCH_CAP * 4;

/// Shared free-buffer list returned to a [`PacketPool`] on batch drop.
pub type SharedFreePool = Rc<RefCell<Vec<Vec<u8>>>>;

/// Reusable per-endpoint datagram buffer pool with hit/miss counters.
pub struct PacketPool {
  free: SharedFreePool,
  hits: u64,
  misses: u64,
}

impl PacketPool {
  /// Creates an empty pool sized for [`POOL_CAP`] recycled buffers.
  #[must_use]
  pub fn new() -> Self {
    Self {
      free: Rc::new(RefCell::new(Vec::with_capacity(POOL_CAP))),
      hits: 0,
      misses: 0,
    }
  }

  /// Borrows a cleared buffer with at least `min_cap` capacity.
  pub fn take(&mut self, min_cap: usize) -> Vec<u8> {
    if let Some(mut buf) = self.free.borrow_mut().pop() {
      buf.clear();
      if buf.capacity() < min_cap {
        buf.reserve(min_cap - buf.capacity());
      }
      self.hits = self.hits.saturating_add(1);
      buf
    } else {
      self.misses = self.misses.saturating_add(1);
      Vec::with_capacity(min_cap)
    }
  }

  /// Returns `buf` to the pool when it holds fewer than [`POOL_CAP`] entries.
  pub fn put(&mut self, mut buf: Vec<u8>) {
    buf.clear();
    let mut free = self.free.borrow_mut();
    if free.len() < POOL_CAP {
      free.push(buf);
    }
  }

  /// Returns a shared handle to the underlying free-buffer list.
  #[inline]
  #[must_use]
  pub fn shared_free(&self) -> SharedFreePool {
    Rc::clone(&self.free)
  }

  /// Cumulative pool hits.
  #[inline]
  #[must_use]
  pub const fn hits(&self) -> u64 {
    self.hits
  }

  /// Cumulative pool misses.
  #[inline]
  #[must_use]
  pub const fn misses(&self) -> u64 {
    self.misses
  }
}

impl Default for PacketPool {
  fn default() -> Self {
    Self::new()
  }
}

/// Returns `buf` to `pool` unless it already holds [`POOL_CAP`] entries.
#[inline]
pub fn recycle_buf(pool: &mut Vec<Vec<u8>>, mut buf: Vec<u8>) {
  buf.clear();
  if pool.len() < POOL_CAP {
    pool.push(buf);
  }
}

/// Returns `buf` to a shared free list unless it already holds [`POOL_CAP`] entries.
#[inline]
pub fn recycle_shared(free: &SharedFreePool, mut buf: Vec<u8>) {
  buf.clear();
  let mut free = free.borrow_mut();
  if free.len() < POOL_CAP {
    free.push(buf);
  }
}

/// Takes a cleared buffer of at least `cap` bytes from `pool`.
#[inline]
pub fn take_buf(pool: &mut Vec<Vec<u8>>, cap: usize) -> Vec<u8> {
  match pool.pop() {
    Some(mut buf) if buf.capacity() >= cap => {
      buf.clear();
      buf
    }
    _ => Vec::with_capacity(cap),
  }
}

/// Drops every queued datagram bound for `addr`, recycling its buffer.
pub fn drop_pending(
  pool: &mut Vec<Vec<u8>>,
  pending: &mut VecDeque<(SocketAddr, Vec<u8>)>,
  addr: SocketAddr,
) {
  pending.retain_mut(|(dst, buf)| {
    if *dst != addr {
      return true;
    }
    recycle_buf(pool, mem::take(buf));
    false
  });
}

/// Whether retrying the same datagram may succeed once the socket is ready.
#[inline]
pub fn is_transient_send_err(err: &UdpError) -> bool {
  matches!(
    err,
    UdpError::Io(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted)
  )
}

/// Whether the socket rejected a datagram because it exceeds the path MTU.
#[inline]
pub fn is_message_too_long(err: &UdpError) -> bool {
  matches!(err, UdpError::Io(err) if err.kind() == ErrorKind::MessageTooLong)
}

/// Contiguous same-destination prefix chosen for one non-blocking batch send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendPrefix {
  /// Destination shared by the prefix.
  pub addr: SocketAddr,
  /// Datagrams in the same-destination prefix.
  pub addr_cnt: usize,
  /// Initial datagrams of the prefix sharing one payload length.
  pub same_len_cnt: usize,
  /// Payload length shared by `same_len_cnt`.
  pub first_len: usize,
  /// Coalesced segment size when GSO applies.
  pub gso_seg: Option<SegSize>,
}

impl SendPrefix {
  /// Plans the largest same-destination prefix suitable for GSO or batch send.
  #[must_use]
  pub fn plan(pending: &VecDeque<(SocketAddr, Vec<u8>)>, gso_max_seg: u16) -> Self {
    let take = pending.len().min(BATCH_CAP);
    let addr = pending[0].0;
    let mut addr_cnt = 1;
    while addr_cnt < take && pending[addr_cnt].0 == addr {
      addr_cnt += 1;
    }
    let first_len = pending[0].1.len();
    let mut same_len_cnt = 1;
    while same_len_cnt < addr_cnt && pending[same_len_cnt].1.len() == first_len {
      same_len_cnt += 1;
    }
    let gso_seg = if same_len_cnt >= 2 && first_len >= 2 && first_len <= usize::from(gso_max_seg) {
      u16::try_from(first_len).ok().and_then(SegSize::new)
    } else {
      None
    };
    Self {
      addr,
      addr_cnt,
      same_len_cnt,
      first_len,
      gso_seg,
    }
  }
}

/// Outcome of one non-blocking prefix send.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchSend {
  /// Datagrams accepted by the driver.
  pub cnt: usize,
  /// Whether the send used GSO coalescing.
  pub used_gso: bool,
}

/// Sends `seg_li` according to `plan` through GSO or the batch path.
///
/// `None` reports a non-blocking socket that would have waited, mirroring the
/// underlying [`UdpSock`] try-send contract.
pub fn try_send_prefix<D: UdpDriver>(
  sock: &UdpSock<D>,
  plan: &SendPrefix,
  seg_li: &[&[u8]],
) -> Option<Result<BatchSend, UdpError>> {
  if let Some(seg) = plan.gso_seg {
    return sock
      .try_send_gso_vec(&seg_li[..plan.same_len_cnt], plan.addr, seg)
      .map(|res| {
        res.map(|byte_cnt| BatchSend {
          cnt: (byte_cnt / plan.first_len).min(plan.same_len_cnt),
          used_gso: true,
        })
      });
  }
  sock
    .try_send_slice_batch(&seg_li[..plan.addr_cnt], &[plan.addr])
    .map(|res| {
      res.map(|cnt| BatchSend {
        cnt: cnt.min(plan.addr_cnt),
        used_gso: false,
      })
    })
}
