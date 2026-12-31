//! Core-local pool of socket message slots.
//!
//! Every `recvmsg`/`sendmsg` shape in the net feature stages its kernel-visible
//! header in one of these slots: the scatter-gather datagram paths use the whole
//! inline slice table, while the single-buffer paths use only its first entry.
//! The slot is owned by a core-local pool, so the header address the kernel keeps
//! until completion never moves and a steady-state datagram allocates nothing.

use std::{
  cell::RefCell,
  mem::{ManuallyDrop, size_of, zeroed},
  ptr::null_mut,
};

use hio_posix::net::SockAddrBuf;
#[cfg(feature = "udp")]
use hio_posix::net_ext::CTRL_WORD_CNT;
use libc::{iovec, msghdr, sockaddr_storage};

use crate::cancel::BoxRawGuard;

/// Entries the inline slice table of one message slot holds.
///
/// A vector within this bound stages into the pooled slot without allocating.
pub(crate) const IOV_BUF_LEN: usize = 8;

/// Kernel-visible metadata of one in-flight socket message.
///
/// A slot is owned by a core-local pool, so the header address the kernel keeps
/// until completion never moves and a steady-state datagram allocates nothing.
pub(crate) struct MsgSlot {
  /// Header the kernel reads and updates.
  pub(crate) msg: msghdr,
  /// Source address of a receive or destination address of a send.
  pub(crate) addr: SockAddrBuf,
  /// Inline scatter/gather table; a single-iov datagram uses `slice_li[0]`.
  pub(crate) slice_li: [iovec; IOV_BUF_LEN],
  /// Ancillary words of a coalesced datagram, read by the udp paths.
  #[cfg(feature = "udp")]
  pub(crate) ctrl: [u64; CTRL_WORD_CNT],
}

impl MsgSlot {
  /// Empty slot whose fields every submission overwrites.
  fn new() -> Self {
    Self {
      // SAFETY: `msghdr` and `iovec` are plain C structures that are valid when
      // zeroed, and every field the kernel reads is assigned by the submission.
      msg: unsafe { zeroed() },
      addr: SockAddrBuf::uninit(),
      // SAFETY: forwarded from the note above.
      slice_li: unsafe { zeroed() },
      #[cfg(feature = "udp")]
      ctrl: [0; CTRL_WORD_CNT],
    }
  }

  /// Clears the kernel-visible state a finished message may leave behind.
  ///
  /// Only the header pointer and length fields plus the offered address length
  /// are rewritten; the address storage, the ancillary words and the unused
  /// slice entries are either overwritten by the next submission or bounded by
  /// the fields cleared here, so returning a slot costs a handful of stores
  /// instead of zeroing the whole value.
  #[inline]
  fn reset(&mut self) {
    self.msg.msg_name = null_mut();
    self.msg.msg_namelen = 0;
    self.msg.msg_iov = null_mut();
    self.msg.msg_iovlen = 0;
    self.msg.msg_control = null_mut();
    self.msg.msg_controllen = 0;
    self.msg.msg_flags = 0;
    self.slice_li[0].iov_base = null_mut();
    self.slice_li[0].iov_len = 0;
    // A receive offers the whole storage again; keeping the short length the
    // kernel reported for a previous datagram would truncate a later address.
    self.addr.set_len(size_of::<sockaddr_storage>() as _);
  }
}

/// Idle message slots one core keeps for its next socket messages.
const MSG_SLOT_KEEP: usize = 16;

/// Slots allocated together on a core's first socket message.
const MSG_SLOT_SEED: usize = 4;

thread_local! {
  /// Idle message slots of this core, reused by every socket message.
  static MSG_SLOT_LI: RefCell<Vec<BoxRawGuard<MsgSlot>>> = RefCell::new(
    (0..MSG_SLOT_SEED)
      .map(|_| BoxRawGuard::new(MsgSlot::new()))
      .collect(),
  );
}

/// Owns one pooled message slot and returns it to this core afterwards.
///
/// The slot is held through a raw pointer, so moving this guard into an
/// operation token never retags the allocation the kernel still writes into.
pub(crate) struct MsgSlotGuard(ManuallyDrop<BoxRawGuard<MsgSlot>>);

impl MsgSlotGuard {
  /// Takes an idle slot, allocating one only when every slot is in flight.
  pub(crate) fn new() -> Self {
    let slot = MSG_SLOT_LI
      .try_with(|li| li.borrow_mut().pop())
      .ok()
      .flatten()
      .unwrap_or_else(|| BoxRawGuard::new(MsgSlot::new()));
    Self(ManuallyDrop::new(slot))
  }

  /// Writable address of the slot, which stays fixed while the guard lives.
  #[inline]
  pub(crate) fn as_mut_ptr(&mut self) -> *mut MsgSlot {
    self.0.as_mut_ptr()
  }

  /// Read-only address of the slot, which stays fixed while the guard lives.
  #[cfg(feature = "udp")]
  #[inline]
  pub(crate) fn as_ptr(&self) -> *const MsgSlot {
    self.0.as_ptr()
  }
}

impl Drop for MsgSlotGuard {
  fn drop(&mut self) {
    // SAFETY: `Drop` runs once when the guard is destroyed, and `self.0` is never read again.
    let slot = unsafe { ManuallyDrop::take(&mut self.0) };
    // Clear the header pointers and the offered address length so no address of
    // the finished request survives into the next one. Writing through the raw
    // pointer reuses the slot in place, so no reference to it is created and the
    // payload buffers are not rewritten.
    // SAFETY: this guard is the only handle to the slot, and the completion that
    // last named it has landed, so the kernel no longer reads it.
    unsafe { (*slot.as_mut_ptr()).reset() };
    // A core in teardown may already have released its thread-local state; the
    // slot then drops with the closure instead of returning to the pool.
    let _ = MSG_SLOT_LI.try_with(|li| {
      let mut idle_li = li.borrow_mut();
      if idle_li.len() < MSG_SLOT_KEEP {
        idle_li.push(slot);
      }
    });
  }
}
