//! Core-local pools of batch slice and metadata tables.
//!
//! A steady-state batch allocates nothing: a batched receive or send returns its
//! slice and metadata tables to the core after clearing every raw pointer. The
//! message slots those batches stage live in the shared [`crate::net::msg`] pool.

use std::{cell::RefCell, mem::take, net::SocketAddr};

use hio_posix::net_ext::BATCH_MAX;
use hio_trait::{IoSliceMutRaw, IoSliceRaw, UdpPktMeta};

use super::*;

/// Idle batch table pairs one core keeps for its next batched transfers.
const BATCH_TABLE_KEEP: usize = 2;

/// Owns the pooled table of one batched receive and returns it afterwards.
///
/// The slice table carries raw payload pointers and the meta table the
/// per-datagram results, so both are cleared before they return to the core's
/// pool and no stale pointer survives into the next request. Steady-state
/// batches therefore allocate nothing, exactly like the pooled message slots.
pub(super) struct BatchRecvTable {
  /// Payload slots the decomposition fills.
  pub(super) slice_li: Vec<IoSliceMutRaw>,
  /// Per-datagram metadata the receive fills.
  pub(super) meta_li: Vec<UdpPktMeta>,
}

impl BatchRecvTable {
  /// Takes an idle pair and stages `want` empty slots in each table.
  pub(super) fn new(want: usize) -> Self {
    let pooled = BATCH_RECV_TABLE_LI
      .try_with(|li| li.borrow_mut().pop())
      .ok()
      .flatten();
    let mut this = match pooled {
      Some((slice_li, meta_li)) => Self { slice_li, meta_li },
      None => Self {
        slice_li: Vec::with_capacity(BATCH_MAX),
        meta_li: Vec::with_capacity(BATCH_MAX),
      },
    };
    this.slice_li.clear();
    this.slice_li.resize_with(want, || IoSliceMutRaw::EMPTY);
    this.meta_li.clear();
    this.meta_li.resize_with(want, || META_ZERO);
    this
  }
}

impl Drop for BatchRecvTable {
  fn drop(&mut self) {
    let mut slice_li = take(&mut self.slice_li);
    let mut meta_li = take(&mut self.meta_li);
    // Stale raw pointers never survive into a later request.
    slice_li.clear();
    meta_li.clear();
    // A core in teardown may already have released its thread-local state; the
    // table then drop with this guard instead of returning to the pool.
    let _ = BATCH_RECV_TABLE_LI.try_with(|li| {
      let mut idle_li = li.borrow_mut();
      if idle_li.len() < BATCH_TABLE_KEEP {
        idle_li.push((slice_li, meta_li));
      }
    });
  }
}

/// Owns the pooled table of one batched send and returns it afterwards.
pub(super) struct BatchSendTable {
  /// Payload slots the decomposition fills.
  pub(super) slice_li: Vec<IoSliceRaw>,
  /// Destination address of every datagram.
  pub(super) addr_li: Vec<SocketAddr>,
}

impl BatchSendTable {
  /// Takes an idle pair and stages `want` empty slots in each table.
  pub(super) fn new(want: usize) -> Self {
    let pooled = BATCH_SEND_TABLE_LI
      .try_with(|li| li.borrow_mut().pop())
      .ok()
      .flatten();
    let mut this = match pooled {
      Some((slice_li, addr_li)) => Self { slice_li, addr_li },
      None => Self {
        slice_li: Vec::with_capacity(BATCH_MAX),
        addr_li: Vec::with_capacity(BATCH_MAX),
      },
    };
    this.slice_li.clear();
    this.slice_li.resize_with(want, || IoSliceRaw::EMPTY);
    this.addr_li.clear();
    this.addr_li.resize_with(want, || META_ZERO.addr);
    this
  }
}

impl Drop for BatchSendTable {
  fn drop(&mut self) {
    let mut slice_li = take(&mut self.slice_li);
    let mut addr_li = take(&mut self.addr_li);
    // Stale payload pointers never survive into a later request.
    slice_li.clear();
    addr_li.clear();
    let _ = BATCH_SEND_TABLE_LI.try_with(|li| {
      let mut idle_li = li.borrow_mut();
      if idle_li.len() < BATCH_TABLE_KEEP {
        idle_li.push((slice_li, addr_li));
      }
    });
  }
}

/// Idle receive-side batch slice and packet-metadata table.
type RecvBatchTable = (Vec<IoSliceMutRaw>, Vec<UdpPktMeta>);
/// Idle send-side batch slice and peer-address table.
type SendBatchTable = (Vec<IoSliceRaw>, Vec<SocketAddr>);

thread_local! {
  /// Idle receive-side batch table of this core, reused by every batch.
  static BATCH_RECV_TABLE_LI: RefCell<Vec<RecvBatchTable>> =
    const { RefCell::new(Vec::new()) };
  /// Idle send-side batch table of this core, reused by every batch.
  static BATCH_SEND_TABLE_LI: RefCell<Vec<SendBatchTable>> =
    const { RefCell::new(Vec::new()) };
}
