//! Select tokens and the sealed receiver trait.

use core::{
  marker::PhantomData,
  mem::{self, MaybeUninit},
  ptr::{self, NonNull},
};
use std::sync::Arc;

use hio_queue::{RawQueue, RawSelectQueue};

use crate::{
  async_rx::{AsyncRx, MAsyncRx},
  block_rx::{MRx, Rx},
  error::SelectError,
  flavor::{FlavorMc, FlavorSelect},
  sel_state::{SelHandle, SelState},
  shared::ChanShared,
  wait::WaitReg,
};

/// Inline claim storage: the widest token is `MpmcSeg`'s `(block, offset)` pair.
const INLINE_TOK_BYTE_CNT: usize = 16;
/// Byte storage preserving per-byte pointer provenance for inline select tokens.
///
/// Public only because [`SelectRx::read_selected_token`] names it; the field
/// stays private so no caller outside this module can build one.
#[doc(hidden)]
#[derive(Clone, Copy)]
#[repr(C, align(8))]
pub struct RawTok([MaybeUninit<u8>; INLINE_TOK_BYTE_CNT]);

impl RawTok {
  /// Uninitialized inline token storage for a probe to fill in place.
  #[inline]
  pub(super) const fn uninit() -> Self {
    Self([MaybeUninit::uninit(); INLINE_TOK_BYTE_CNT])
  }
}

type DropClaimFn = unsafe fn(NonNull<()>, Option<RawTok>);

/// Pointer to the erased shared kernel plus the flavor's release hook.
pub(super) type DropClaim = (NonNull<()>, DropClaimFn);

/// Ready-slot token yielded by `Select` and consumed via `tok.recv(&rx)`.
///
/// The `'a` lifetime is the borrow of the registered receivers, so no receiver
/// can be dropped while the token is alive. This is what makes the
/// unclaimed-token path sound on queues that do not claim eagerly: a live token
/// still names a live queue slot. Dropping the `Select` itself stays legal,
/// because a token refers to the receiver's queue, not to the selector.
///
/// If dropped without calling [`SelectToken::recv`] on an eagerly claiming queue (`MPMC`),
/// any claimed slot is released automatically so neither payloads nor queue capacity leak.
///
/// Dropping the receiver while its token is alive does not compile:
///
/// ```compile_fail
/// let (tx, rx) = hio_chan::spsc::bounded_block::<u32>(4);
/// tx.send(1).expect("send");
/// let mut sel = hio_chan::Select::new(hio_chan::SelectMode::Rr);
/// sel.add(&rx);
/// let tok = sel.try_select().expect("ready");
/// drop(sel);
/// drop(rx);
/// drop(tok);
/// ```
#[must_use = "call `tok.recv(&rx)` to consume the selected item"]
pub struct SelectToken<'a> {
  pub(super) raw: SelectRaw,
  /// Ties the token to every receiver registered in the owning `Select<'a>`.
  _life: PhantomData<&'a ()>,
}

/// Lifetime-erased token payload produced by a receiver and later wrapped in a
/// [`SelectToken<'a>`] by the selector that owns the borrow.
///
/// Public only so the sealed receiver trait can name it; fields stay private.
#[doc(hidden)]
pub struct SelectRaw {
  pub(super) slot_idx: usize,
  pub(super) rx_addr: usize,
  pub(super) raw: RawTok,
  pub(super) drop_claim: Option<(NonNull<()>, DropClaimFn)>,
}

// SAFETY: a token may cross threads whether or not its slot is claimed. A
// claimed slot (`CLAIM_ON_SELECT`) belongs to an MPMC queue whose `Sync`
// receiver permits `recv` and whose claim release is atomic, so both operations
// are valid on any thread. An unclaimed token belongs to an SPSC/MPSC queue
// whose receiver is `!Sync`: only the borrowing thread can call `recv`, and
// dropping the token elsewhere is a no-op.
unsafe impl Send for SelectToken<'_> {}
// SAFETY: `raw` and `drop_claim` are immutable until exclusive `recv` / `Drop` consumes `self`.
unsafe impl Sync for SelectToken<'_> {}

impl<'a> SelectToken<'a> {
  /// Wraps a lifetime-erased receiver token in the selector's borrow lifetime.
  #[inline]
  pub(super) fn from_raw(raw: SelectRaw) -> Self {
    Self {
      raw,
      _life: PhantomData,
    }
  }

  /// Slot index assigned when the channel was added via `Select::add`.
  #[inline]
  pub const fn slot_idx(&self) -> usize {
    self.raw.slot_idx
  }

  /// Reads the selected payload from matching receiver `rx`, panicking if mismatched.
  #[inline]
  pub fn recv<R: SelectRx>(mut self, rx: &R) -> R::Item {
    assert_eq!(
      self.raw.rx_addr,
      rx.select_addr(),
      "SelectToken must be consumed by the exact receiver that produced it"
    );
    let raw = self.raw.raw;
    if let Some((ptr, release_fn)) = self.raw.drop_claim.take() {
      // SAFETY: `None` drops only the held `Arc<ChanShared<F>>` before `rx` reads `raw`.
      unsafe { release_fn(ptr, None) };
    }
    // SAFETY: `raw` was produced by `try_sel_on::<F>` for this matching `rx_addr`.
    unsafe { rx.read_selected_token(raw) }
  }
}

impl Drop for SelectToken<'_> {
  #[inline]
  fn drop(&mut self) {
    if let Some((ptr, release_fn)) = self.raw.drop_claim.take() {
      // SAFETY: releases the claimed element and drops the held `Arc<ChanShared<F>>`.
      unsafe { release_fn(ptr, Some(self.raw.raw)) };
    }
  }
}

/// Prevents a foreign receiver with an unusual alignment from entering the
/// tagged-pointer slot representation.
pub(super) mod sealed {
  use super::{DropClaim, RawTok};

  /// Implemented only by the channel receivers this crate defines.
  pub trait Sealed {
    /// Probes without attaching a borrow lifetime, writing the queue token
    /// straight into `out`; the caller assembles the lifetime-erased token.
    ///
    /// # Safety
    ///
    /// `out` must be valid for writes of one [`RawTok`].
    unsafe fn try_sel_tok(&self, out: *mut RawTok) -> bool;

    /// Release hook for a slot claimed by [`Self::try_sel_tok`].
    ///
    /// Only called when [`SelectRx::CLAIM_ON_SELECT`](super::SelectRx::CLAIM_ON_SELECT)
    /// is `true`.
    fn sel_claim(&self) -> DropClaim;
  }
}

/// Sealed helper trait implemented by all selectable channel receiver types.
pub trait SelectRx: sealed::Sealed {
  /// Item type yielded by this receiver.
  type Item: Send;

  /// Unique address of the underlying shared channel kernel for token validation.
  fn select_addr(&self) -> usize;

  /// Attaches a `SelHandle` readiness hook to this receiver's wait registry.
  ///
  /// Returns the channel end's SC wake-protocol mode, so the selector learns
  /// whether every bound channel pairs with the producer-side `sc_fence`.
  ///
  /// # Errors
  ///
  /// Returns [`SelectError::AlreadySelected`] when a single-waiter receiver is
  /// already bound to another selector; the existing binding stays intact.
  fn bind_sel(&self, sel: SelHandle) -> Result<bool, SelectError>;

  /// Detaches any selector hook belonging to `state_ptr`.
  fn unbind_sel(&self, state_ptr: *const SelState);

  /// Marks the bound selector as about to wait (`armed`), or polling again.
  fn set_sel_armed(&self, armed: bool);

  /// `true` when a winning probe claims a slot that must be released if unread.
  const CLAIM_ON_SELECT: bool;

  /// Non-destructively probes and claims a raw select token if an item is available.
  #[inline]
  fn try_sel<'a>(&'a self, slot_idx: usize) -> Option<SelectToken<'a>> {
    let mut raw = RawTok::uninit();
    // SAFETY: `raw` is a live, writable `RawTok`.
    if !unsafe { sealed::Sealed::try_sel_tok(self, ptr::from_mut(&mut raw)) } {
      return None;
    }
    Some(SelectToken::from_raw(SelectRaw {
      slot_idx,
      rx_addr: self.select_addr(),
      raw,
      drop_claim: Self::CLAIM_ON_SELECT.then(|| sealed::Sealed::sel_claim(self)),
    }))
  }

  /// Returns `true` when items may be buffered or channel is closed cleanly without consuming.
  fn may_be_ready(&self) -> bool;

  /// Returns `true` when all paired senders dropped and queue is empty.
  fn is_sel_closed(&self) -> bool;

  /// Consumes `raw` produced by [`Self::try_sel`] cleanly.
  ///
  /// # Safety
  ///
  /// `raw` must originate from `Self::try_sel` on the identical receiver instance and be called once.
  #[doc(hidden)]
  unsafe fn read_selected_token(&self, raw: RawTok) -> Self::Item;
}

#[inline]
pub(super) fn pack_token_into<Tok: Copy>(tok: Tok, out: *mut RawTok) {
  // Monomorphization-constant layout guards, so an oversized token is a
  // compile error instead of a runtime panic in a shipped path.
  const {
    assert!(
      mem::size_of::<Tok>() <= INLINE_TOK_BYTE_CNT,
      "RawSelectQueue::Token exceeds 16-byte SelectToken inline buffer"
    );
    assert!(mem::align_of::<Tok>() <= mem::align_of::<RawTok>());
  }
  // SAFETY: caller guarantees `out` is writable; bounds & alignment verified
  // above; copies `Tok` bytes (preserving provenance) into `out`.
  unsafe {
    ptr::copy_nonoverlapping(
      ptr::from_ref(&tok).cast::<u8>(),
      (*out).0.as_mut_ptr().cast::<u8>(),
      mem::size_of::<Tok>(),
    )
  };
}

#[inline]
pub(super) unsafe fn unpack_token<Tok: Copy>(raw: RawTok) -> Tok {
  // SAFETY: caller ensures `raw` holds an initialized `Tok` packed via `pack_token`.
  unsafe { ptr::read(raw.0.as_ptr().cast::<Tok>()) }
}

unsafe fn release_sel_claim<F: FlavorSelect>(ptr: NonNull<()>, unread: Option<RawTok>)
where
  <F::SelQ as RawSelectQueue>::Token: Copy,
{
  // SAFETY: `ptr` was built by `Arc::into_raw(Arc::clone(shared))` once for this token.
  let shared = unsafe { Arc::from_raw(ptr.as_ptr().cast::<ChanShared<F>>()) };
  if let Some(raw) = unread {
    // SAFETY: `raw` packs `F::SelQ::Token` from `try_select` and was never read via `recv`.
    let tok = unsafe { unpack_token::<<F::SelQ as RawSelectQueue>::Token>(raw) };
    // SAFETY: releases the claimed slot and drops any payload cleanly.
    unsafe { shared.inner.sel_queue().drop_token(tok) };
    shared.on_recv();
  }
}

#[inline]
pub(super) fn try_sel_tok_shared<F: FlavorSelect>(shared: &ChanShared<F>, out: *mut RawTok) -> bool
where
  <F::SelQ as RawSelectQueue>::Token: Copy,
{
  // SAFETY: the channel handle owns the consumer endpoint for this flavor.
  let Some(tok) = (unsafe { shared.inner.sel_queue().try_select() }) else {
    return false;
  };
  pack_token_into(tok, out);
  true
}

#[inline]
pub(super) unsafe fn read_sel_shared<F: FlavorSelect>(
  shared: &ChanShared<F>,
  raw: RawTok,
) -> F::Item
where
  <F::SelQ as RawSelectQueue>::Token: Copy,
{
  // SAFETY: `raw` packs `F::SelQ::Token` from `try_select` cleanly.
  let tok = unsafe { unpack_token::<<F::SelQ as RawSelectQueue>::Token>(raw) };
  // SAFETY: caller owns unique token from `try_select` and consumes once.
  let item = unsafe { shared.inner.sel_queue().read_token(tok) };
  shared.on_recv();
  item
}

macro_rules! impl_select_rx {
  ($ty:ty, $bound:path) => {
    impl<F> sealed::Sealed for $ty
    where
      F: FlavorSelect + $bound,
      <F::SelQ as RawSelectQueue>::Token: Copy,
    {
      #[inline]
      unsafe fn try_sel_tok(&self, out: *mut RawTok) -> bool {
        try_sel_tok_shared(&self.shared, out)
      }

      #[inline]
      fn sel_claim(&self) -> DropClaim {
        let raw_arc = Arc::into_raw(Arc::clone(&self.shared))
          .cast::<()>()
          .cast_mut();
        // SAFETY: `Arc::into_raw` never returns null.
        let nn = unsafe { NonNull::new_unchecked(raw_arc) };
        (nn, release_sel_claim::<F> as DropClaimFn)
      }
    }

    impl<F> SelectRx for $ty
    where
      F: FlavorSelect + $bound,
      <F::SelQ as RawSelectQueue>::Token: Copy,
    {
      type Item = F::Item;

      const CLAIM_ON_SELECT: bool = <F::SelQ as RawSelectQueue>::CLAIM_ON_SELECT;

      #[inline]
      fn select_addr(&self) -> usize {
        Arc::as_ptr(&self.shared).addr()
      }

      #[inline]
      fn bind_sel(&self, sel: SelHandle) -> Result<bool, SelectError> {
        let sc = self.shared.rx_wait.sc();
        if !self.shared.rx_wait.add_sel(sel) {
          return Err(SelectError::AlreadySelected);
        }
        Ok(sc)
      }

      #[inline]
      fn unbind_sel(&self, state_ptr: *const SelState) {
        self.shared.rx_wait.remove_sel(state_ptr);
      }

      #[inline]
      fn set_sel_armed(&self, armed: bool) {
        if armed {
          self.shared.rx_wait.arm_sel();
        } else {
          self.shared.rx_wait.disarm_sel();
        }
      }

      #[inline]
      fn may_be_ready(&self) -> bool {
        !self.shared.inner.queue().is_empty() || self.shared.is_rx_closed()
      }

      #[inline]
      fn is_sel_closed(&self) -> bool {
        self.shared.is_rx_closed() && self.shared.inner.queue().is_empty()
      }

      #[inline]
      unsafe fn read_selected_token(&self, raw: RawTok) -> Self::Item {
        // SAFETY: invariant forwarded from `SelectRx::read_selected_token`.
        unsafe { read_sel_shared(&self.shared, raw) }
      }
    }
  };
}

impl_select_rx!(Rx<F>, FlavorSelect);
impl_select_rx!(AsyncRx<F>, FlavorSelect);
impl_select_rx!(MRx<F>, FlavorMc);
impl_select_rx!(MAsyncRx<F>, FlavorMc);
