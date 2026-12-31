//! Multishot `recvmsg` machinery for managed datagram receives.
//!
//! The socket keeps one multishot `recvmsg` entry armed, the kernel selects
//! blocks from the managed pool provided buffer ring, and every completion is
//! parsed into a pooled payload with its source address and ancillary metadata.
//! A kernel that rejects the form retires it for the whole loop, and every
//! managed receive then runs the single-shot `recvmsg` entry instead.

use hio_posix::net_ext::CTRL_BYTE_CNT;
use hio_trait::{IoError, IoResult};

use super::*;

mod driver;
mod parse;

use driver::RecvmsgOutcome;
pub(crate) use driver::{RecvmsgPump, udp_recvmsg_managed};
use parse::decode_recvmsg_meta;

use crate::multishot::{
  Completion, MultiShotEntry, MultiShotPump, MultiShotState, MultiShotWait, drop_entry, open_entry,
  prune_finished, pump_entry_li, resolve_entry,
};

/// Bytes every selected block reserves ahead of the payload.
///
/// The submission names one address region and one ancillary region, so the
/// kernel writes its [`IoUringRecvmsgOut`], the peer address and the ancillary
/// data there and starts the payload behind the whole reservation.
const RECVMSG_NAME_RESERVE: usize = size_of::<libc::sockaddr_storage>();

/// Ancillary bytes every selected block reserves ahead of the payload.
///
/// A plain datagram receive carries no ancillary interest, but the reservation
/// keeps the block layout one formula for every completion.
const RECVMSG_CTRL_RESERVE: usize = CTRL_BYTE_CNT;

/// Header plus reservations of one selected block.
const RECVMSG_HEAD_RESERVE: usize =
  size_of::<IoUringRecvmsgOut>() + RECVMSG_NAME_RESERVE + RECVMSG_CTRL_RESERVE;

const _: () = assert!(RECVMSG_HEAD_RESERVE > size_of::<IoUringRecvmsgOut>());

/// Packs one slot key into the multishot `recvmsg` identifier range.
#[inline]
pub(crate) fn recvmsg_udata(key: ReadyKey) -> u64 {
  UDATA_RECVMSG_BASE | key.encode()
}

/// Unpacks a `recvmsg` identifier written by [`recvmsg_udata`].
#[inline]
fn recvmsg_key(user_data: u64) -> ReadyKey {
  ReadyKey::decode(user_data & !UDATA_RECVMSG_BASE)
}

/// Resolves a `recvmsg` identifier to its slot key, rejecting any value outside
/// the datagram range.
#[inline]
pub(crate) fn recvmsg_key_of(user_data: u64) -> Option<ReadyKey> {
  (user_data >= UDATA_RECVMSG_BASE).then(|| recvmsg_key(user_data))
}

/// One datagram a multishot `recvmsg` entry received.
///
/// The kernel wrote the payload into a block of the provided buffer ring; the
/// completion parse copied only the payload into a pooled rental and kept the
/// source address and ancillary metadata beside it, so a queued datagram costs
/// one rental and no per-datagram allocation.
pub(crate) struct RecvmsgItem {
  /// Source address, payload length, segment size and ECN bits.
  pub(crate) meta: UdpPktMeta,
  /// Pooled block holding the payload.
  pub(crate) buf: UringManagedBuf,
}

/// What one managed `recvmsg` produced.
///
/// Datagrams queue as [`RecvmsgItem`]; the outcomes a caller observes on an
/// empty queue are the entry flags the stream entry of [`crate::recvm`] also
/// reports: a retirement after the ring ran dry or the kernel rejected the
/// form, and a raw per-socket error.
pub(crate) struct MultiRecvMsg {
  /// Shared descriptor and arm flags.
  pub(crate) state: MultiShotState,
  /// Ring the kernel selects blocks from.
  pub(crate) pbuf: Rc<PbufRing>,
  /// Kernel-visible header naming the address and ancillary reservations.
  ///
  /// The kernel reads the reservation lengths when it accepts the entry, so
  /// the header lives behind the entry key and not behind one call frame.
  msg: Box<libc::msghdr>,
  /// Datagrams no caller has taken yet, each copied into one pooled block.
  ready_li: VecDeque<RecvmsgItem>,
}

impl MultiRecvMsg {
  /// Whether the entry is still armed in the kernel.
  #[inline]
  pub(crate) fn is_armed(&self) -> bool {
    self.state.armed
  }

  /// Whether the entry still needs an arm entry in the ring.
  ///
  /// A block that cannot carry the kernel header plus both reservations would
  /// make the kernel reject every datagram, so the entry stays disarmed and
  /// the single-shot managed receive keeps serving the socket. An incremental
  /// ring is disarmed for the same reason: it keeps a selected block with the
  /// kernel and appends the next datagram behind the previous one, while the
  /// completion parse reads one whole block from its base.
  fn wants_arm(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.retired
      && !state.cancelling
      && !state.closing
      && state.terminal.is_none()
      && !self.pbuf.is_incremental()
      && self.pbuf.buf_len() as usize >= RECVMSG_HEAD_RESERVE
      && self.ready_li.len() < MULTI_READY_MAX
  }

  /// Outcome a poll reports when no queued datagram remains.
  ///
  /// `None` means the caller parks on the entry, or falls back when the loop
  /// retired the form on another handle.
  fn idle_outcome(&self) -> Option<RecvmsgOutcome> {
    // A per-socket error outlives the completion that reported it only until
    // the waiting caller takes it; the entry then leaves the slab, so the next
    // receive arms a fresh entry instead of replaying the old error.
    self
      .state
      .terminal
      .map(|code| RecvmsgOutcome::Err(IoError::from(io::Error::from_raw_os_error(code))))
      .or_else(|| self.state.retired.then_some(RecvmsgOutcome::Unsupported))
  }
}

impl MultiShotEntry for MultiRecvMsg {
  type Item = RecvmsgItem;
  type Outcome = RecvmsgOutcome;

  #[inline]
  fn state(&self) -> &MultiShotState {
    &self.state
  }

  #[inline]
  fn state_mut(&mut self) -> &mut MultiShotState {
    &mut self.state
  }

  #[inline]
  fn item_queue(&self) -> &VecDeque<RecvmsgItem> {
    &self.ready_li
  }

  #[inline]
  fn item_queue_mut(&mut self) -> &mut VecDeque<RecvmsgItem> {
    &mut self.ready_li
  }

  #[inline]
  fn idle(&self) -> Option<RecvmsgOutcome> {
    self.idle_outcome()
  }

  #[inline]
  fn arm_wanted(&self) -> bool {
    self.wants_arm()
  }

  #[inline]
  fn finished(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.cancelling
      && !state.closing
      && self.ready_li.is_empty()
      && (state.retired || state.terminal.is_some())
  }

  fn build_arm(&mut self, key: ReadyKey) -> Option<Sqe> {
    let fd = self.state.fd.as_ref()?;
    // The reservation lengths are re-stated on every arm, so a re-armed entry
    // never depends on the header an earlier construction left behind; the
    // kernel reads them when it accepts the entry.
    let msg = &mut *self.msg;
    msg.msg_namelen = RECVMSG_NAME_RESERVE as _;
    msg.msg_controllen = RECVMSG_CTRL_RESERVE as _;
    // The kernel receives into the selected block, so the header names no
    // buffers of its own and an empty scatter list asks for the block size.
    msg.msg_name = null_mut();
    msg.msg_control = null_mut();
    msg.msg_iov = null_mut();
    msg.msg_iovlen = 0;
    Some(
      Sqe::prep_recvmsg_multishot(fd.as_raw_fd(), msg, self.pbuf.bgid(), 0, recvmsg_udata(key))
        .with_maybe_fixed(self.state.fixed_idx),
    )
  }

  #[inline]
  fn wrap_item(item: RecvmsgItem) -> RecvmsgOutcome {
    RecvmsgOutcome::Datagram(item)
  }

  #[inline]
  fn retire(&mut self) {
    self.state.retired = true;
  }

  #[inline]
  fn set_terminal(&mut self, code: i32) {
    self.state.terminal = Some(code);
  }

  fn discard_completion(&mut self, bid: Option<u16>, res: i32, _buf_more: bool) {
    // The payload was never parsed, so the whole block recycles at once through
    // the dropped rental.
    if let Some(bid) = bid
      && let Some(block) = self.pbuf.take_buf(bid, res as usize)
    {
      drop(block);
    }
  }

  fn take_completion(
    &mut self,
    bid: Option<u16>,
    res: i32,
    more: bool,
    _buf_more: bool,
  ) -> Completion<RecvmsgItem> {
    match bid {
      Some(bid) if more => match self.pbuf.take_buf(bid, res as usize) {
        Some(block) => {
          // The parse reads the kernel block in place and only the payload is
          // copied into a pooled rental.
          match decode_recvmsg_meta(&block) {
            Some((meta, payload)) => match self.pbuf.rent_pooled(payload) {
              Some(buf) => Completion::Item(RecvmsgItem { meta, buf }),
              // The pool that owned the block is gone, so this entry can no
              // longer serve the socket and retires with its kernel request.
              None => Completion::Retire,
            },
            // A block whose header or address cannot be decoded cannot serve
            // any datagram, so the entry retires with its kernel request.
            None => Completion::Retire,
          }
        }
        // A bid the ring cannot resolve means the selection is out of step
        // with the ring, so the entry retires instead of losing datagrams.
        None => Completion::Retire,
      },
      // An armed datagram entry reports every datagram with a continuation, so
      // a completion that ends the entry means the kernel executed the
      // submission single-shot: the old-kernel signature, retired for good.
      Some(bid) => {
        if let Some(block) = self.pbuf.take_buf(bid, res as usize) {
          drop(block);
        }
        Completion::FormRejected
      }
      // Data without a selected block cannot be handed out from this ring.
      None => Completion::Retire,
    }
  }

  fn on_enobuf(&mut self) -> bool {
    // Re-arming a socket whose ring ran dry was observed to deliver nothing
    // (issue 198), so the entry retires and the socket falls back to the
    // single-shot managed receive.
    self.state.retired = true;
    true
  }
}
