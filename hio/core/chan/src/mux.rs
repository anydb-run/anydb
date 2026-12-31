//! Weighted batch-draining homogeneous `Multiplex` / `Mux` stream backed by `SelState`.

use core::{
  future::{Future, poll_fn},
  num::NonZeroUsize,
  task::Poll,
  time::Duration,
};
use std::{sync::Arc, time::Instant};

use hio_queue::RawQueue;

/// Non-zero form of the default per-turn drain weight.
const DEFAULT_WEIGHT_NZ: NonZeroUsize = NonZeroUsize::MIN.saturating_add(DEFAULT_WEIGHT - 1);

const _: () = assert!(DEFAULT_WEIGHT > 0);

use crate::{
  async_tx::AsyncTx,
  block_tx::MTx,
  error::{RecvErr, RecvTimeoutErr, SelectError, TryRecvErr},
  flavor::{FlavorMp, FlavorNew, FlavorSelect},
  sel_state::{SLOT_CAP, SelArmed, SelArmedGuard, SelAsyncGuard, SelBlock, SelHandle, SelState},
  shared::{ChanShared, async_sc_cap, deadline_after},
  stream::race_timer,
  wait::WaitReg,
};
#[cfg(feature = "rt")]
use crate::{rt::wait_wheel, ui_wake::ChanUiGate};

/// Default batch drain quota per selected channel before rotating to the next ready stream.
///
/// Above the common bounded capacity (`100`), so one turn drains a full ring
/// through the cached pop path and only the final empty probe reads a
/// producer-owned line. Shorter quotas re-scan every stream several times per
/// ring, and each scan costs a remote cursor load: on the four-stream
/// `multiplex4` scene a quota of 128 measures about 10ns per message against
/// 12-13ns at 32, matching `crossfire`'s default.
pub const DEFAULT_WEIGHT: usize = 128;

struct MuxChan<F: FlavorSelect> {
  shared: Arc<ChanShared<F>>,
  weight: usize,
  closed: bool,
}

/// Homogeneous multi-channel multiplexer draining cached bursts sequentially in O(1) switches.
pub struct Multiplex<F: FlavorSelect> {
  state: Arc<SelState>,
  chan_li: Vec<MuxChan<F>>,
  cur_idx: usize,
  cur_quota: usize,
  /// Streams not latched closed yet, so `try_recv` settles closure in O(1).
  open_cnt: usize,
  /// Set between [`SelArmed::arm_all`] calls, while senders mark the bitmap.
  armed: bool,
  /// Whether every attached stream uses the SC wake protocol, i.e. whether the
  /// selector's own arm edge may use a hardware fence instead of the
  /// process-wide flush. One asymmetric stream forces the flush, which is sound
  /// for both kinds.
  sc_all: bool,
}

/// Concise alias for [`Multiplex`].
pub type Mux<F> = Multiplex<F>;

impl<F: FlavorSelect> Default for Multiplex<F> {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl<F: FlavorSelect> Multiplex<F> {
  /// Constructs an empty multiplexer with `DEFAULT_WEIGHT` batch affinity.
  pub fn new() -> Self {
    Self {
      state: SelState::new(),
      chan_li: Vec::new(),
      cur_idx: 0,
      cur_quota: 0,
      open_cnt: 0,
      armed: false,
      sc_all: true,
    }
  }

  /// Returns the readiness bitmap and wait state shared by every attached stream.
  #[inline]
  pub fn state(&self) -> &Arc<SelState> {
    &self.state
  }

  /// Creates, binds, and attaches a new bounded stream with per-turn drain weight `weight`.
  fn try_attach_stream(
    &mut self,
    cap: usize,
    weight: NonZeroUsize,
  ) -> Result<Arc<ChanShared<F>>, SelectError>
  where
    F: FlavorNew,
  {
    let slot_idx = self.chan_li.len();
    SelState::check_slot(slot_idx)?;
    Ok(self.attach_stream_unchecked(slot_idx, cap, weight))
  }

  /// Attaches a stream after `slot_idx < SLOT_CAP` has been verified.
  fn attach_stream_unchecked(
    &mut self,
    slot_idx: usize,
    cap: usize,
    weight: NonZeroUsize,
  ) -> Arc<ChanShared<F>>
  where
    F: FlavorNew,
  {
    // A flavor may ignore the requested bound (unbounded queues) or fix it
    // (`One`), so the stream's protocol follows the constructed queue's own
    // capacity. The selector keeps the strictest edge any attached stream needs.
    let flavor = F::new(cap);
    let sc = async_sc_cap(flavor.queue().cap());
    self.sc_all &= sc;
    let shared = ChanShared::new_sc(flavor, sc, sc);
    let handle = SelHandle::new(Arc::clone(&self.state), slot_idx);
    let _ = shared.rx_wait.add_sel(handle);
    self.chan_li.push(MuxChan {
      shared: Arc::clone(&shared),
      weight: weight.get(),
      closed: false,
    });
    self.open_cnt += 1;
    shared
  }

  /// Creates and attaches a new bounded stream sender with `DEFAULT_WEIGHT`.
  ///
  /// # Errors
  ///
  /// Returns [`SelectError::Full`] once the multiplexer holds [`SLOT_CAP`] streams.
  #[inline]
  pub fn try_bounded_tx(&mut self, cap: usize) -> Result<MTx<F>, SelectError>
  where
    F: FlavorNew + FlavorMp,
  {
    self.try_bounded_tx_with_weight(cap, DEFAULT_WEIGHT_NZ)
  }

  /// Creates and attaches a new stream sender with per-turn drain weight `weight`.
  ///
  /// # Errors
  ///
  /// Returns [`SelectError::Full`] once the multiplexer holds [`SLOT_CAP`] streams.
  pub fn try_bounded_tx_with_weight(
    &mut self,
    cap: usize,
    weight: NonZeroUsize,
  ) -> Result<MTx<F>, SelectError>
  where
    F: FlavorNew + FlavorMp,
  {
    self.try_attach_stream(cap, weight).map(MTx::from_shared)
  }

  /// Creates and attaches a new exclusive async bounded stream sender with `DEFAULT_WEIGHT`.
  ///
  /// # Errors
  ///
  /// Returns [`SelectError::Full`] once the multiplexer holds [`SLOT_CAP`] streams.
  #[inline]
  pub fn try_bounded_async_tx(&mut self, cap: usize) -> Result<AsyncTx<F>, SelectError>
  where
    F: FlavorNew,
  {
    self
      .try_attach_stream(cap, DEFAULT_WEIGHT_NZ)
      .map(AsyncTx::from_shared)
  }

  /// Creates and attaches a new bounded stream sender with `DEFAULT_WEIGHT`.
  ///
  /// # Panics
  ///
  /// Panics if more than [`SLOT_CAP`] streams are attached; prefer [`Self::try_bounded_tx`].
  #[inline]
  pub fn bounded_tx(&mut self, cap: usize) -> MTx<F>
  where
    F: FlavorNew + FlavorMp,
  {
    self.bounded_tx_with_weight(cap, DEFAULT_WEIGHT_NZ)
  }

  /// Creates and attaches a new stream sender configured with per-turn drain weight `weight`.
  ///
  /// # Panics
  ///
  /// Panics if more than [`SLOT_CAP`] streams are attached; prefer [`Self::try_bounded_tx_with_weight`].
  pub fn bounded_tx_with_weight(&mut self, cap: usize, weight: NonZeroUsize) -> MTx<F>
  where
    F: FlavorNew + FlavorMp,
  {
    let slot_idx = self.chan_li.len();
    assert!(
      SelState::check_slot(slot_idx).is_ok(),
      "Multiplex supports at most {SLOT_CAP} streams"
    );
    MTx::from_shared(self.attach_stream_unchecked(slot_idx, cap, weight))
  }

  /// Creates and attaches a new exclusive async bounded stream sender with `DEFAULT_WEIGHT`.
  ///
  /// Unlike [`Self::bounded_tx`], this does not require `FlavorMp`, enabling
  /// `Mux<spsc::Ring<T>>` fan-in where each producer pair owns a dedicated
  /// CAS-free ring with async full-ring backpressure.
  ///
  /// # Panics
  ///
  /// Panics if more than [`SLOT_CAP`] streams are attached; prefer [`Self::try_bounded_async_tx`].
  #[inline]
  pub fn bounded_async_tx(&mut self, cap: usize) -> AsyncTx<F>
  where
    F: FlavorNew,
  {
    let slot_idx = self.chan_li.len();
    assert!(
      SelState::check_slot(slot_idx).is_ok(),
      "Multiplex supports at most {SLOT_CAP} streams"
    );
    AsyncTx::from_shared(self.attach_stream_unchecked(slot_idx, cap, DEFAULT_WEIGHT_NZ))
  }

  /// Probes `chan_li[idx]` without touching producer-owned counts on a miss.
  ///
  /// Probing sender counts or queue lengths pulls producer cache lines across
  /// cores during sweeps, so a miss only inspects the slot head.
  #[inline(always)]
  fn pop_slot(chan_li: &[MuxChan<F>], idx: usize) -> Option<F::Item> {
    // SAFETY: callers validate `idx < chan_li.len()`.
    let ch = unsafe { chan_li.get_unchecked(idx) };
    if ch.closed {
      return None;
    }
    // SAFETY: the channel handle owns the consumer endpoint for this flavor.
    if let Some(val) = unsafe { ch.shared.inner.queue().try_pop() } {
      ch.shared.on_recv();
      return Some(val);
    }
    None
  }

  #[inline]
  fn pop_on_bit_slot(state: &SelState, chan_li: &mut [MuxChan<F>], idx: usize) -> Option<F::Item> {
    let ch = chan_li.get_mut(idx)?;
    if ch.closed {
      state.clear_bit(idx);
      return None;
    }
    // Clear the readiness bit *before* probing: a sender that pushes afterwards
    // sets the bit again, so its edge is never wiped by this clear.
    state.clear_bit(idx);
    // SAFETY: the channel handle owns the consumer endpoint for this flavor.
    if let Some(val) = unsafe { ch.shared.inner.queue().try_pop() } {
      ch.shared.on_recv();
      return Some(val);
    }
    if ch.shared.is_rx_closed() && ch.shared.inner.queue().is_empty() {
      ch.closed = true;
    }
    None
  }

  /// Latches every closed stream, `true` while at least one stream stays open.
  #[cold]
  #[inline(never)]
  fn settle_closed(&mut self) -> bool {
    for ch in &mut self.chan_li {
      if ch.closed {
        continue;
      }
      if ch.shared.is_rx_closed() && ch.shared.inner.queue().is_empty() {
        ch.closed = true;
        self.open_cnt -= 1;
      }
    }
    self.open_cnt != 0
  }

  /// Pops directly from the active hot stream while its burst quota remains.
  #[inline(always)]
  fn pop_hot_inline(&mut self) -> Option<F::Item> {
    if self.cur_quota > 0 && self.cur_idx < self.chan_li.len() {
      if let Some(val) = Self::pop_slot(&self.chan_li, self.cur_idx) {
        self.cur_quota -= 1;
        return Some(val);
      }
      self.cur_quota = 0;
    }
    None
  }

  /// Scans ready bitmap bits and peers from `(cur_idx + 1) % n`.
  ///
  /// When `skip_cur` is true, [`Self::pop_hot_inline`] just probed `cur_idx`, so
  /// the linear sweep skips it.
  #[inline]
  fn scan_fast(&mut self, skip_cur: bool) -> Option<F::Item> {
    let n = self.chan_li.len();
    if n == 0 {
      return None;
    }
    let scan_cnt = if skip_cur { n - 1 } else { n };
    let next = self.cur_idx + 1;
    let start_idx = if next >= n { 0 } else { next };
    if self.armed {
      let state = &self.state;
      let chan_li = &mut self.chan_li;
      let cur_idx = &mut self.cur_idx;
      let cur_quota = &mut self.cur_quota;
      let open_cnt = &mut self.open_cnt;
      let found = state.find_ready_from(start_idx, |idx| {
        let was_open = chan_li.get(idx).is_some_and(|ch| !ch.closed);
        let val = Self::pop_on_bit_slot(state, chan_li, idx);
        if was_open && chan_li[idx].closed {
          *open_cnt -= 1;
        }
        let val = val?;
        *cur_idx = idx;
        *cur_quota = chan_li[idx].weight.saturating_sub(1);
        Some(val)
      });
      if found.is_some() {
        return found;
      }
    }
    for off in 0..scan_cnt {
      // `start_idx + off` stays below `2 * n`, so a compare wraps it.
      let idx = start_idx + off;
      let idx = if idx >= n { idx - n } else { idx };
      if let Some(val) = Self::pop_slot(&self.chan_li, idx) {
        self.cur_idx = idx;
        self.cur_quota = self.chan_li[idx].weight.saturating_sub(1);
        return Some(val);
      }
    }
    None
  }

  /// Scans the active stream and then set bitmap words once without barriers.
  #[inline]
  fn try_recv_fast(&mut self) -> Option<F::Item> {
    let had_hot = self.cur_quota > 0 && self.cur_idx < self.chan_li.len();
    if let Some(val) = self.pop_hot_inline() {
      return Some(val);
    }
    self.scan_fast(had_hot)
  }

  /// Checks after a park fence whether any non-closed stream has buffered data or closed.
  fn has_ready_post_barrier(&mut self) -> bool {
    if self.state.any_ready() {
      return true;
    }
    for (idx, ch) in self.chan_li.iter_mut().enumerate() {
      if ch.closed {
        continue;
      }
      if !ch.shared.inner.queue().is_empty() || ch.shared.is_rx_closed() {
        self.state.set_bit(idx);
        return true;
      }
    }
    false
  }

  /// Attempts to pop one item across streams cleanly with weighted batch affinity.
  #[inline]
  pub fn try_recv(&mut self) -> Result<F::Item, TryRecvErr> {
    if self.open_cnt == 0 {
      return Err(TryRecvErr::Closed);
    }
    let had_hot = self.cur_quota > 0 && self.cur_idx < self.chan_li.len();
    if let Some(val) = self.pop_hot_inline() {
      return Ok(val);
    }
    // Only a full miss settles which streams closed: a hit stays off the
    // sender counts and queue lengths.
    match self.scan_fast(had_hot) {
      Some(val) => Ok(val),
      None if self.settle_closed() => Err(TryRecvErr::Empty),
      None => Err(TryRecvErr::Closed),
    }
  }

  /// Cold fallback for [`Self::recv`] once the hot active stream drained empty.
  #[cold]
  #[inline(never)]
  fn recv_slow(&mut self, had_hot: bool) -> Result<F::Item, RecvErr> {
    if let Some(val) = self.scan_fast(had_hot) {
      return Ok(val);
    }
    match self.block_deadline(None) {
      Ok(val) => Ok(val),
      Err(RecvTimeoutErr::Closed | RecvTimeoutErr::Timeout) => Err(RecvErr::Closed),
    }
  }

  /// Blocks until an item arrives from any stream or all streams close.
  #[inline]
  pub fn recv(&mut self) -> Result<F::Item, RecvErr> {
    let had_hot = self.cur_quota > 0 && self.cur_idx < self.chan_li.len();
    if let Some(val) = self.pop_hot_inline() {
      return Ok(val);
    }
    self.recv_slow(had_hot)
  }

  /// Blocks for at most `dur` until an item arrives or all streams close.
  pub fn recv_timeout(&mut self, dur: Duration) -> Result<F::Item, RecvTimeoutErr> {
    self.block_deadline(Some(deadline_after(Instant::now(), dur)))
  }

  /// Asynchronously pops next ready item across all multiplexed streams.
  pub async fn recv_async(&mut self) -> Result<F::Item, RecvErr> {
    // An immediately ready pop must not pay the two `Arc` clones and drops
    // that the arm/disarm guards below need.
    match self.try_recv() {
      Ok(val) => return Ok(val),
      Err(TryRecvErr::Closed) => return Err(RecvErr::Closed),
      Err(TryRecvErr::Empty) => {}
    }
    let state = Arc::clone(&self.state);
    let _disarm = SelAsyncGuard::new(Arc::clone(&state));
    let mut mux = SelArmedGuard::new(self);
    poll_fn(|cx| match mux.get().try_recv() {
      Ok(val) => Poll::Ready(Ok(val)),
      Err(TryRecvErr::Closed) => Poll::Ready(Err(RecvErr::Closed)),
      Err(TryRecvErr::Empty) => {
        mux.set_armed(true);
        // The arm edge must cover every attached stream: one asymmetric stream
        // forces the process-wide flush, which also pairs with the SC streams'
        // per-message fence.
        let sc_all = mux.get().sc_all;
        if state.arm_async(cx.waker(), sc_all, || mux.get().has_ready_post_barrier()) {
          cx.waker().wake_by_ref();
        }
        Poll::Pending
      }
    })
    .await
  }

  /// Asynchronously pops racing against `timer`.
  pub async fn recv_with_timer<'t, TF>(&mut self, timer: TF) -> Result<F::Item, RecvTimeoutErr>
  where
    TF: Future<Output = ()> + 't,
  {
    let state = Arc::clone(&self.state);
    race_timer(
      self.recv_async(),
      timer,
      |res| res.map_err(|RecvErr::Closed| RecvTimeoutErr::Closed),
      |_| {
        // The raced future drops with this call, and its guard disarms every
        // stream; disarm here too so the timeout path never leaves them armed.
        state.disarm_async();
        Err(RecvTimeoutErr::Timeout)
      },
    )
    .await
  }

  /// Asynchronously pops racing against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub async fn recv_timeout_async(&mut self, dur: Duration) -> Result<F::Item, RecvTimeoutErr> {
    self.recv_with_timer(wait_wheel(dur)).await
  }

  /// Binds a coalesced UI wake adapter firing once per frame across all streams (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub fn bind_ui_wake<A: hio_trait::UiWakeAdapter + 'static>(&self, adapter: A) -> Arc<ChanUiGate> {
    self.state.bind_ui(adapter)
  }
}

/// Blocking entry shares [`SelBlock::block_deadline`]'s pre-park spin, deadline
/// arithmetic and arm/disarm sequence with [`crate::Select`].
impl<'a, F: FlavorSelect> SelBlock<'a> for Multiplex<F> {
  type Tok = F::Item;

  #[inline]
  fn state_arc(&self) -> &Arc<SelState> {
    &self.state
  }

  #[inline]
  fn try_fast_tok(&mut self) -> Option<Self::Tok> {
    self.try_recv_fast()
  }

  #[inline]
  fn try_once_tok(&mut self) -> Result<Self::Tok, TryRecvErr> {
    self.try_recv()
  }

  #[inline]
  fn recheck_ready(&mut self) -> bool {
    self.has_ready_post_barrier()
  }

  #[inline]
  fn sc_all(&self) -> bool {
    self.sc_all
  }
}

impl<F: FlavorSelect> SelArmed for Multiplex<F> {
  /// Senders pay nothing for a bound multiplexer until it is armed, so
  /// callers arm right before sleeping and disarm as soon as they poll again.
  fn arm_all(&mut self, armed: bool) {
    // A wake clears the per-registry armed bit so later senders in the same
    // burst stay on the fast path. Re-arming must therefore restore every
    // registry even when the local flag already reads armed; only a redundant
    // disarm can be skipped.
    if !armed && !self.armed {
      return;
    }
    if armed && !self.armed {
      self.state.clear_all();
    }
    self.armed = armed;
    // Published first: every registry derives its armed flag from it.
    self.state.set_armed(armed);
    for ch in &self.chan_li {
      if armed {
        if !ch.closed {
          ch.shared.rx_wait.arm_sel();
        }
      } else {
        ch.shared.rx_wait.disarm_sel();
      }
    }
  }
}

impl<F: FlavorSelect> Drop for Multiplex<F> {
  fn drop(&mut self) {
    let state_ptr = Arc::as_ptr(&self.state);
    for ch in &self.chan_li {
      ch.shared.rx_wait.remove_sel(state_ptr);
      // The multiplexer is the sole receiver of every attached stream, so
      // releasing that endpoint unblocks senders that would otherwise park on
      // a full ring forever.
      ch.shared.dec_rx();
    }
    self.state.disarm_async();
  }
}
