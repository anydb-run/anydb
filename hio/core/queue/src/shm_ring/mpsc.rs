//! Multi-producer single-consumer shared-memory ring implementation.

use core::{
  hint::spin_loop,
  marker::PhantomData,
  mem::MaybeUninit,
  ptr::{self, NonNull},
  sync::atomic::{AtomicU64, Ordering},
};

use hio_trait::ShmRegion;

use super::{KIND_MPSC, ShmMpscRing, ShmMpscSlot, ShmRingCtx};
use crate::{cast_aligned_mut, error::ShmError};

impl<'a, T: Copy> ShmMpscRing<'a, T> {
  /// Returns exact byte count required for an MPSC ring of capacity `cap`.
  pub fn required_byte_len(cap: u32) -> Result<usize, ShmError> {
    ShmRingCtx::required_byte_len::<T, ShmMpscSlot<T>>(cap)
  }

  /// Initializes a fresh MPSC ring inside an aligned shared memory slice.
  pub fn init_in_slice(buf: &'a mut [MaybeUninit<u8>], cap: u32) -> Result<Self, ShmError> {
    // SAFETY: a slice's data pointer is never null, even when it is empty.
    let base = unsafe { NonNull::new_unchecked(buf.as_mut_ptr().cast::<u8>()) };
    // SAFETY: `buf` is uniquely borrowed across initialization.
    unsafe { Self::init_raw(base, buf.len(), cap) }
  }

  /// Initializes a fresh MPSC ring over a raw mapped shared-memory region.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must be exclusively writable during initialization
  /// and remain mapped for lifetime `'a`.
  pub unsafe fn init_raw(base: NonNull<u8>, byte_len: usize, cap: u32) -> Result<Self, ShmError> {
    // SAFETY: caller guarantees an exclusively writable region.
    let (ctx, buf_cap) =
      unsafe { ShmRingCtx::init::<T, ShmMpscSlot<T>>(base, byte_len, cap, KIND_MPSC) }?;
    let ring = Self::from_ctx(ctx, buf_cap);
    for seq in 0..u64::from(buf_cap) {
      let slot = ring.slot(seq);
      // SAFETY: initializing turn counters across `0..buf_cap` during exclusive init.
      unsafe { ptr::write(ptr::addr_of_mut!((*slot).turn), AtomicU64::new(seq)) };
    }
    Ok(ring)
  }

  /// Attaches to an already-initialized MPSC ring in shared memory.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must stay mapped for `'a` and producers must be
  /// mutually trusted against mid-push crashes.
  pub unsafe fn attach_raw(base: NonNull<u8>, byte_len: usize) -> Result<Self, ShmError> {
    // SAFETY: caller guarantees mapped memory stays valid for `'a`.
    let (ctx, buf_cap) =
      unsafe { ShmRingCtx::attach::<T, ShmMpscSlot<T>>(base, byte_len, KIND_MPSC) }?;
    Ok(Self::from_ctx(ctx, buf_cap))
  }

  /// Attaches to an initialized [`ShmRegion`].
  ///
  /// # Safety
  ///
  /// Caller ensures the shared region contains a validly initialized MPSC ring
  /// and producers are mutually trusted against mid-push crashes.
  pub unsafe fn attach_shm<R: ShmRegion>(region: &'a R) -> Result<Self, ShmError> {
    // SAFETY: the region exposes a valid mapping of `region.len()` bytes.
    let (ctx, buf_cap) =
      unsafe { ShmRingCtx::attach_shm::<T, ShmMpscSlot<T>, R>(region, KIND_MPSC) }?;
    Ok(Self::from_ctx(ctx, buf_cap))
  }

  /// Builds the ring from a validated context and its slot span.
  fn from_ctx(ctx: ShmRingCtx, buf_cap: u32) -> Self {
    Self {
      ctx,
      buf_cap: u64::from(buf_cap),
      shift: buf_cap.trailing_zeros(),
      _marker: PhantomData,
    }
  }

  #[inline]
  fn slot(&self, seq: u64) -> *mut ShmMpscSlot<T> {
    // Bit-stride permutation across `0..buf_cap` avoids cache-line ping-pong across writers.
    let masked = seq & self.ctx.mask;
    let idx = if self.shift >= 4 {
      (((masked & 7) << (self.shift - 3)) | (masked >> 3)) as usize
    } else {
      masked as usize
    };
    // SAFETY: `idx < buf_cap` lies inside the validated data region.
    unsafe {
      cast_aligned_mut::<ShmMpscSlot<T>>(self.ctx.base.as_ptr().add(self.ctx.data_off)).add(idx)
    }
  }

  /// Configured queue capacity.
  #[inline]
  pub const fn cap(&self) -> u32 {
    self.ctx.cap()
  }

  /// Approximate queued count.
  #[inline]
  pub fn len(&self) -> u32 {
    self.ctx.len()
  }

  /// Whether no committed element is waiting to be popped.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.ctx.is_empty()
  }

  /// Attempts to enqueue `val` across concurrent writers. Returns `Err(val)` when full.
  pub fn try_push(&self, val: T) -> Result<(), T> {
    let mut tail = self.ctx.prod_tail().load(Ordering::Relaxed);
    // Contended retries step with a `spin_loop` pause: no OS yield is
    // meaningful across processes, and a peer that already moved gets a
    // window to finish before the next probe.
    loop {
      // With `cap == buf_cap` no tail positions are skipped, so `slot.turn <
      // tail` alone proves the ring full and the hot path never touches the
      // consumer-owned cache line. A ring with skipped positions (`cap <
      // buf_cap`) can report a released slot while still full, so only there
      // does the producer read `cons_head`.
      if self.ctx.cap < self.buf_cap {
        let head = self.ctx.cons_head().load(Ordering::Acquire);
        // A stale `tail` can lag behind `head` after a concurrent producer
        // advanced it; `wrapping_sub` then reports a full distance instead of a
        // saturated `0` that would let this producer overwrite a live slot.
        if tail.wrapping_sub(head) >= self.ctx.cap {
          let latest = self.ctx.prod_tail().load(Ordering::Relaxed);
          if latest != tail {
            tail = latest;
            spin_loop();
            continue;
          }
          return Err(val);
        }
      }
      let slot = self.slot(tail);
      // SAFETY: `slot` points to a live `ShmMpscSlot<T>` inside the validated ring.
      let turn = unsafe { &(*slot).turn }.load(Ordering::Acquire);
      if turn < tail {
        let latest = self.ctx.prod_tail().load(Ordering::Relaxed);
        if latest != tail {
          tail = latest;
          spin_loop();
          continue;
        }
        return Err(val);
      }
      if turn > tail {
        // A peer claimed `tail` between the two loads: pause before re-reading.
        spin_loop();
        tail = self.ctx.prod_tail().load(Ordering::Relaxed);
        continue;
      }
      match self.ctx.prod_tail().compare_exchange_weak(
        tail,
        tail.wrapping_add(1),
        Ordering::AcqRel,
        Ordering::Relaxed,
      ) {
        Ok(_) => {
          // SAFETY: this producer won `tail`, and `turn == tail` proved the prior consumer finished.
          unsafe { (*(*slot).val.get()).write(val) };
          // SAFETY: `slot` remains valid for `'a`.
          unsafe { &(*slot).turn }.store(tail.wrapping_add(1), Ordering::Release);
          return Ok(());
        }
        Err(observed) => {
          tail = observed;
          spin_loop();
        }
      }
    }
  }

  /// Attempts to dequeue the next element from the single consumer side.
  pub fn try_pop(&self) -> Option<T> {
    let head = self.ctx.cons_head().load(Ordering::Relaxed);
    let slot = self.slot(head);
    // SAFETY: `slot` points to a live `ShmMpscSlot<T>` inside the validated ring.
    let turn = unsafe { &(*slot).turn }.load(Ordering::Acquire);
    if turn != head.wrapping_add(1) {
      return None;
    }
    // SAFETY: winning producer committed the slot via `Release` store of `head + 1`.
    let val = unsafe { (*(*slot).val.get()).assume_init() };
    // Publish slot availability before advancing `cons_head` so producers never observe
    // updated `head` alongside a stale `turn < tail`.
    // SAFETY: release slot back to producers at sequence `head + buf_cap`.
    unsafe { &(*slot).turn }.store(head.wrapping_add(self.buf_cap), Ordering::Release);
    self
      .ctx
      .cons_head()
      .store(head.wrapping_add(1), Ordering::Release);
    Some(val)
  }
}
