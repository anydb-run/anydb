//! Cross-process shared-memory lock-free SPSC and MPSC rings.
//!
//! Every pointer stored inside shared memory is expressed as a byte offset
//! relative to the mapped region base, so distinct virtual addresses produced by
//! independent `mmap` or `MapViewOfFile` calls in separate processes work cleanly.
//! Synchronization relies strictly on hardware `Acquire`/`Release` orderings;
//! process-private asymmetric barriers (`SYS_membarrier` or
//! `FlushProcessWriteBuffers`) are forbidden here.
//!
//! # Crash isolation boundary
//!
//! [`ShmSpscRing`] isolates producer and consumer state cleanly for untrusted
//! multi-process workers (one ring per worker PID). [`ShmMpscRing`] assumes
//! mutually trusting producers: if a producer process crashes after reserving
//! `tail` via CAS and before committing `slot.turn` with `Release`, the consumer
//! cannot advance past that incomplete slot and later messages stall at that
//! head-of-line position.

use core::{
  cell::{Cell, UnsafeCell},
  marker::PhantomData,
  mem::{MaybeUninit, align_of, size_of},
  ptr::{self, NonNull},
  sync::atomic::{AtomicU64, Ordering},
};

use hio_trait::{ShmRegion, assert_align, assert_size};

use crate::{
  cast_aligned_const, cast_aligned_mut, elem_size_align,
  error::ShmError,
  layout_hash,
  shm_util::{CACHE_LINE_ALIGN, check_region_bound, payload_layout, region_align, region_base},
};

/// Shared magic tagging `ShmRingHdr` (`"HIOSHMRG"` little-endian).
pub const RING_MAGIC: u64 = 0x4752_4D48_534F_4951;
/// Header wire format version.
pub const RING_VERSION: u32 = 1;
/// Ring flavor tag for `ShmSpscRing`.
const KIND_SPSC: u32 = 1;
/// Ring flavor tag for `ShmMpscRing`.
const KIND_MPSC: u32 = 2;
/// Byte length of the fixed header block: header plus both cursor lines.
const HDR_END: usize =
  size_of::<ShmRingHdr>() + size_of::<ShmProducerLine>() + size_of::<ShmConsumerLine>();

/// Byte offset of the producer cursor line from the ring base.
pub const PROD_LINE_OFF: usize = size_of::<ShmRingHdr>();

/// Byte offset of the consumer cursor line from the ring base.
pub const CONS_LINE_OFF: usize = PROD_LINE_OFF + size_of::<ShmProducerLine>();

/// Cache-line isolated shared ring header located at offset 0.
#[repr(C, align(128))]
pub struct ShmRingHdr {
  /// Fixed magic constant identifying an initialized shared ring.
  pub magic: u64,
  /// Format version (`RING_VERSION`).
  pub version: u32,
  /// Queue kind tag (`KIND_SPSC` or `KIND_MPSC`).
  pub kind: u32,
  /// 64-bit fingerprint covering element layout and queue geometry.
  pub layout_hash: u64,
  /// Logical capacity requested by caller (`>= 1`).
  pub cap: u32,
  /// Power-of-two internal slot count (`>= 2`).
  pub buf_cap: u32,
  /// Index bitmask `buf_cap - 1`.
  pub mask: u32,
  /// Byte size of `T`.
  pub elem_size: u32,
  /// Byte alignment of `T`.
  pub elem_align: u32,
  /// Relative byte offset from header base to slot zero.
  pub data_off: u64,
}

assert_align!(ShmRingHdr, 128);
assert_size!(ShmRingHdr, 128);

/// Producer cache line at offset 128.
#[repr(C, align(128))]
struct ShmProducerLine {
  /// Monotonic write sequence committed with `Ordering::Release`.
  pub tail: AtomicU64,
}

assert_align!(ShmProducerLine, 128);
assert_size!(ShmProducerLine, 128);

/// Consumer cache line at offset 256.
#[repr(C, align(128))]
struct ShmConsumerLine {
  /// Monotonic read sequence committed with `Ordering::Release`.
  pub head: AtomicU64,
}

assert_align!(ShmConsumerLine, 128);
assert_size!(ShmConsumerLine, 128);

/// Shared header view both ring flavors read their cursors and geometry from.
#[derive(Clone, Copy)]
struct ShmRingCtx {
  base: NonNull<u8>,
  data_off: usize,
  cap: u64,
  mask: u64,
}

impl ShmRingCtx {
  #[inline]
  fn prod_tail(&self) -> &AtomicU64 {
    // SAFETY: `PROD_LINE_OFF` holds the initialized `ShmProducerLine`.
    unsafe {
      &(*cast_aligned_const::<ShmProducerLine>(self.base.as_ptr().add(PROD_LINE_OFF).cast_const()))
        .tail
    }
  }

  #[inline]
  fn cons_head(&self) -> &AtomicU64 {
    // SAFETY: `CONS_LINE_OFF` holds the initialized `ShmConsumerLine`.
    unsafe {
      &(*cast_aligned_const::<ShmConsumerLine>(self.base.as_ptr().add(CONS_LINE_OFF).cast_const()))
        .head
    }
  }

  /// Configured queue capacity.
  #[inline]
  const fn cap(&self) -> u32 {
    self.cap as u32
  }

  /// Approximate number of elements currently queued.
  #[inline]
  fn len(&self) -> u32 {
    let head = self.cons_head().load(Ordering::Acquire);
    let tail = self.prod_tail().load(Ordering::Acquire);
    // `wrapping_sub` is the cursor's own arithmetic (it wraps at `u64::MAX`);
    // the `.min(cap)` then clamps a stale snapshot instead of hiding a wrap.
    tail.wrapping_sub(head).min(self.cap) as u32
  }

  /// Whether the queue appears empty.
  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Exact byte count a ring of `cap` slots of `S` needs.
  fn required_byte_len<T: Copy, S>(cap: u32) -> Result<usize, ShmError> {
    let (_, _, _, _, total) = ring_geometry::<T, S>(cap)?;
    Ok(total)
  }

  /// Validates the region, writes the header and returns the context plus `buf_cap`.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must be writable and uniquely controlled for setup.
  unsafe fn init<T: Copy, S>(
    base: NonNull<u8>,
    byte_len: usize,
    cap: u32,
    kind: u32,
  ) -> Result<(Self, u32), ShmError> {
    let (buf_cap, mask, data_off, req_align, total) = ring_geometry::<T, S>(cap)?;
    check_region_bound(base, byte_len, req_align, total)?;
    let (elem_size, elem_align) = elem_size_align::<T>()?;
    let meta = RingInitMeta {
      kind,
      elem_size,
      elem_align,
      cap,
      buf_cap,
      mask,
      data_off,
    };
    // SAFETY: region bounds and alignment verified above.
    unsafe { write_ring_hdr(base, &meta) };
    Ok((
      Self {
        base,
        data_off,
        cap: u64::from(cap),
        mask: u64::from(mask),
      },
      buf_cap,
    ))
  }

  /// Validates an existing header and returns the context plus `buf_cap`.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must stay a live readable shared mapping.
  unsafe fn attach<T: Copy, S>(
    base: NonNull<u8>,
    byte_len: usize,
    kind: u32,
  ) -> Result<(Self, u32), ShmError> {
    // SAFETY: caller guarantees the mapping stays valid.
    let (cap, buf_cap, mask, data_off) =
      unsafe { validate_ring_hdr::<T, S>(base, byte_len, kind) }?;
    Ok((
      Self {
        base,
        data_off,
        cap: u64::from(cap),
        mask: u64::from(mask),
      },
      buf_cap,
    ))
  }

  /// Attaches to an initialized [`ShmRegion`].
  ///
  /// # Safety
  ///
  /// The region must hold a validly initialized ring of flavor `kind`.
  unsafe fn attach_shm<T: Copy, S, R: ShmRegion>(
    region: &R,
    kind: u32,
  ) -> Result<(Self, u32), ShmError> {
    let base = region_base(region)?;
    // SAFETY: the region exposes a valid mapping of `region.len()` bytes.
    unsafe { Self::attach::<T, S>(base, region.len(), kind) }
  }
}

/// Bounded lock-free single-producer single-consumer ring over shared memory.
pub struct ShmSpscRing<'a, T: Copy> {
  ctx: ShmRingCtx,
  cached_head: Cell<u64>,
  cached_tail: Cell<u64>,
  _marker: PhantomData<(&'a (), T)>,
}

/// Slot inside [`ShmMpscRing`].
#[repr(C)]
struct ShmMpscSlot<T: Copy> {
  turn: AtomicU64,
  val: UnsafeCell<MaybeUninit<T>>,
}

/// Bounded multi-producer single-consumer ring over shared memory.
///
/// Not tolerant of mid-commit producer crashes; see module documentation.
pub struct ShmMpscRing<'a, T: Copy> {
  ctx: ShmRingCtx,
  buf_cap: u64,
  shift: u32,
  _marker: PhantomData<(&'a (), T)>,
}

/// Computes the stable fingerprint of `(kind, elem_size, elem_align, cap, buf_cap)`.
fn compute_layout_hash(kind: u32, elem_size: u32, elem_align: u32, cap: u32, buf_cap: u32) -> u64 {
  layout_hash(&[kind, elem_size, elem_align, cap, buf_cap, RING_VERSION])
}

/// Resolved ring geometry: `(buf_cap, mask, data_off, req_align, total_byte_len)`.
type RingGeometry = (u32, u32, usize, usize, usize);

/// Validated ring header facts: `(cap, buf_cap, mask, data_off)`.
type RingHeader = (u32, u32, u32, usize);

/// Computes `(buf_cap, mask, data_off, req_align, total_byte_len)` for a slot type `S`.
fn ring_geometry<T, S>(cap: u32) -> Result<RingGeometry, ShmError> {
  if cap == 0 {
    return Err(ShmError::InvalidCap);
  }
  let _ = elem_size_align::<T>()?;
  let buf_cap = cap
    .max(2)
    .checked_next_power_of_two()
    .ok_or(ShmError::InvalidCap)?;
  let mask = buf_cap - 1;
  let slot_align = region_align(align_of::<S>());
  let slot_cnt = usize::try_from(buf_cap).map_err(|_| ShmError::InvalidCap)?;
  let (data_off, total) = payload_layout(HDR_END, slot_align, slot_cnt, size_of::<S>())?;
  Ok((buf_cap, mask, data_off, slot_align, total))
}

struct RingInitMeta {
  kind: u32,
  elem_size: u32,
  elem_align: u32,
  cap: u32,
  buf_cap: u32,
  mask: u32,
  data_off: usize,
}

/// Writes and validates an initialized ring header + zeroed producer/consumer cursors.
///
/// # Safety
///
/// `base..base + total_byte_len` must be writable and uniquely controlled for setup.
unsafe fn write_ring_hdr(base: NonNull<u8>, meta: &RingInitMeta) {
  let hdr_ptr = cast_aligned_mut::<ShmRingHdr>(base.as_ptr());
  let hdr = ShmRingHdr {
    magic: RING_MAGIC,
    version: RING_VERSION,
    kind: meta.kind,
    layout_hash: compute_layout_hash(
      meta.kind,
      meta.elem_size,
      meta.elem_align,
      meta.cap,
      meta.buf_cap,
    ),
    cap: meta.cap,
    buf_cap: meta.buf_cap,
    mask: meta.mask,
    elem_size: meta.elem_size,
    elem_align: meta.elem_align,
    data_off: meta.data_off as u64,
  };
  // SAFETY: `base` is 128-byte aligned and fits `ShmRingHdr` within `total_byte_len`.
  unsafe { ptr::write(hdr_ptr, hdr) };

  // SAFETY: `PROD_LINE_OFF` holds `ShmProducerLine` within the caller-verified region.
  let prod_ptr = cast_aligned_mut::<ShmProducerLine>(unsafe { base.as_ptr().add(PROD_LINE_OFF) });
  // SAFETY: writing initial zero cursors to freshly initialized region.
  unsafe {
    ptr::write(
      prod_ptr,
      ShmProducerLine {
        tail: AtomicU64::new(0),
      },
    );
  }

  // SAFETY: `CONS_LINE_OFF` holds `ShmConsumerLine` within the caller-verified region.
  let cons_ptr = cast_aligned_mut::<ShmConsumerLine>(unsafe { base.as_ptr().add(CONS_LINE_OFF) });
  // SAFETY: writing initial zero cursors to freshly initialized region.
  unsafe {
    ptr::write(
      cons_ptr,
      ShmConsumerLine {
        head: AtomicU64::new(0),
      },
    );
  }
}

/// Validates an already-initialized shared ring header and checks total capacity.
///
/// # Safety
///
/// `base..base + byte_len` must be a valid readable shared memory mapping.
unsafe fn validate_ring_hdr<T: Copy, S>(
  base: NonNull<u8>,
  byte_len: usize,
  expected_kind: u32,
) -> Result<RingHeader, ShmError> {
  check_region_bound(base, byte_len, CACHE_LINE_ALIGN, HDR_END)?;
  // SAFETY: `check_region_bound` proved `HDR_END` fits and `base` is aligned.
  let hdr = cast_aligned_const::<ShmRingHdr>(base.as_ptr().cast_const());
  // Snapshot every field with one volatile read each. A peer holding write
  // access to the mapping can rewrite the header at any moment, so every check
  // and the returned geometry must use this single stack copy instead of
  // re-reading shared memory (closes the attach-time TOCTOU window).
  // SAFETY: `hdr` addresses a readable `ShmRingHdr` inside the mapping, and the
  // volatile reads touch only initialized fields, never struct padding.
  let (magic, version, kind, layout_hash, cap, buf_cap, mask, elem_size, elem_align, data_off) = unsafe {
    (
      ptr::read_volatile(&raw const (*hdr).magic),
      ptr::read_volatile(&raw const (*hdr).version),
      ptr::read_volatile(&raw const (*hdr).kind),
      ptr::read_volatile(&raw const (*hdr).layout_hash),
      ptr::read_volatile(&raw const (*hdr).cap),
      ptr::read_volatile(&raw const (*hdr).buf_cap),
      ptr::read_volatile(&raw const (*hdr).mask),
      ptr::read_volatile(&raw const (*hdr).elem_size),
      ptr::read_volatile(&raw const (*hdr).elem_align),
      ptr::read_volatile(&raw const (*hdr).data_off),
    )
  };
  if magic != RING_MAGIC {
    return Err(ShmError::BadMagic);
  }
  if version != RING_VERSION {
    return Err(ShmError::VersionMismatch);
  }
  if kind != expected_kind {
    return Err(ShmError::KindMismatch);
  }
  let (exp_buf_cap, exp_mask, exp_data_off, req_align, exp_total) = ring_geometry::<T, S>(cap)?;
  if !base.addr().get().is_multiple_of(req_align) {
    return Err(ShmError::Unaligned);
  }
  let (exp_elem_size, exp_elem_align) = elem_size_align::<T>()?;
  let exp_hash = compute_layout_hash(
    expected_kind,
    exp_elem_size,
    exp_elem_align,
    cap,
    exp_buf_cap,
  );
  if layout_hash != exp_hash
    || buf_cap != exp_buf_cap
    || mask != exp_mask
    || elem_size != exp_elem_size
    || elem_align != exp_elem_align
    || data_off != exp_data_off as u64
  {
    return Err(ShmError::LayoutMismatch);
  }
  if byte_len < exp_total {
    return Err(ShmError::BufferTooSmall);
  }
  Ok((cap, exp_buf_cap, exp_mask, exp_data_off))
}

impl<'a, T: Copy> ShmSpscRing<'a, T> {
  /// Returns exact byte count required to host an SPSC ring of capacity `cap`.
  pub fn required_byte_len(cap: u32) -> Result<usize, ShmError> {
    ShmRingCtx::required_byte_len::<T, UnsafeCell<MaybeUninit<T>>>(cap)
  }

  /// Initializes a fresh SPSC ring inside an aligned shared memory slice.
  pub fn init_in_slice(buf: &'a mut [MaybeUninit<u8>], cap: u32) -> Result<Self, ShmError> {
    // SAFETY: a slice's data pointer is never null, even when it is empty.
    let base = unsafe { NonNull::new_unchecked(buf.as_mut_ptr().cast::<u8>()) };
    // SAFETY: `buf` is a unique mutable slice over its entire length.
    unsafe { Self::init_raw(base, buf.len(), cap) }
  }

  /// Initializes a fresh SPSC ring over a raw mapped shared-memory region.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must be exclusively writable during initialization
  /// and remain mapped for lifetime `'a`.
  pub unsafe fn init_raw(base: NonNull<u8>, byte_len: usize, cap: u32) -> Result<Self, ShmError> {
    // SAFETY: caller guarantees an exclusively writable region.
    let (ctx, _) =
      unsafe { ShmRingCtx::init::<T, UnsafeCell<MaybeUninit<T>>>(base, byte_len, cap, KIND_SPSC) }?;
    Ok(Self {
      ctx,
      cached_head: Cell::new(0),
      cached_tail: Cell::new(0),
      _marker: PhantomData,
    })
  }

  /// Attaches to an already-initialized SPSC ring in shared memory.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must remain a live shared mapping for lifetime `'a`.
  pub unsafe fn attach_raw(base: NonNull<u8>, byte_len: usize) -> Result<Self, ShmError> {
    // SAFETY: caller guarantees mapped memory stays valid for `'a`.
    let (ctx, _) =
      unsafe { ShmRingCtx::attach::<T, UnsafeCell<MaybeUninit<T>>>(base, byte_len, KIND_SPSC) }?;
    Ok(Self::with_peer_seed(ctx))
  }

  /// Attaches to an initialized [`ShmRegion`].
  ///
  /// # Safety
  ///
  /// Caller ensures the shared region contains a validly initialized SPSC ring
  /// or concurrent producer/consumer obeying single-producer/single-consumer rules.
  pub unsafe fn attach_shm<R: ShmRegion>(region: &'a R) -> Result<Self, ShmError> {
    // SAFETY: the region exposes a valid mapping of `region.len()` bytes.
    let (ctx, _) =
      unsafe { ShmRingCtx::attach_shm::<T, UnsafeCell<MaybeUninit<T>>, R>(region, KIND_SPSC) }?;
    Ok(Self::with_peer_seed(ctx))
  }

  /// Builds the ring and seeds both caches from the observed consumer cursor.
  fn with_peer_seed(ctx: ShmRingCtx) -> Self {
    let ring = Self {
      ctx,
      cached_head: Cell::new(0),
      cached_tail: Cell::new(0),
      _marker: PhantomData,
    };
    // Synchronize with prior consumer progress: initializing both caches to
    // the observed consumer cursor preserves `cached_head <= head <= tail` and
    // forces the first consumer probe to Acquire-load `prod_tail` rather than
    // reading uninitialized slots from an out-of-date zero cache.
    let head = ring.ctx.cons_head().load(Ordering::Acquire);
    ring.cached_head.set(head);
    ring.cached_tail.set(head);
    ring
  }

  #[inline]
  fn slot_ptr(&self, seq: u64) -> *mut T {
    let idx = (seq & self.ctx.mask) as usize;
    // SAFETY: `data_off + idx * size_of::<T>()` lies inside the validated region.
    unsafe {
      cast_aligned_mut::<MaybeUninit<T>>(self.ctx.base.as_ptr().add(self.ctx.data_off))
        .add(idx)
        .cast::<T>()
    }
  }

  /// Configured queue capacity.
  #[inline]
  pub const fn cap(&self) -> u32 {
    self.ctx.cap()
  }

  /// Approximate number of elements currently queued.
  #[inline]
  pub fn len(&self) -> u32 {
    self.ctx.len()
  }

  /// Whether the queue appears empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.ctx.is_empty()
  }

  /// Whether the queue appears full.
  #[inline]
  pub fn is_full(&self) -> bool {
    self.len() as u64 >= self.ctx.cap
  }

  /// Attempts to enqueue one element without blocking. Returns `Err(val)` if full.
  #[inline]
  pub fn try_push(&self, val: T) -> Result<(), T> {
    let tail = self.ctx.prod_tail().load(Ordering::Relaxed);
    if tail.wrapping_sub(self.cached_head.get()) >= self.ctx.cap {
      let head = self.ctx.cons_head().load(Ordering::Acquire);
      self.cached_head.set(head);
      if tail.wrapping_sub(head) >= self.ctx.cap {
        return Err(val);
      }
    }
    // SAFETY: `tail - head < cap <= buf_cap`, so the producer holds exclusive write access to this slot.
    unsafe { ptr::write(self.slot_ptr(tail), val) };
    self
      .ctx
      .prod_tail()
      .store(tail.wrapping_add(1), Ordering::Release);
    Ok(())
  }

  /// Pushes as many items as fit from `item_li` and returns the count pushed.
  pub fn push_batch(&self, item_li: &[T]) -> usize {
    let want = item_li.len();
    if want == 0 {
      return 0;
    }
    let tail = self.ctx.prod_tail().load(Ordering::Relaxed);
    let mut head = self.cached_head.get();
    let mut avail = (self.ctx.cap.saturating_sub(tail.wrapping_sub(head))) as usize;
    // A short cached view is refreshed once, so a consumer that already freed
    // the whole batch does not shrink this call to the stale remainder.
    if avail < want.min(self.ctx.cap as usize) {
      head = self.ctx.cons_head().load(Ordering::Acquire);
      self.cached_head.set(head);
      avail = (self.ctx.cap.saturating_sub(tail.wrapping_sub(head))) as usize;
    }
    let take_cnt = avail.min(want);
    if take_cnt == 0 {
      return 0;
    }
    for (offset, item) in item_li.iter().take(take_cnt).enumerate() {
      // SAFETY: `offset < avail` ensures every slot up to `tail + take_cnt` is free for writing.
      unsafe { ptr::write(self.slot_ptr(tail.wrapping_add(offset as u64)), *item) };
    }
    self
      .ctx
      .prod_tail()
      .store(tail.wrapping_add(take_cnt as u64), Ordering::Release);
    take_cnt
  }

  /// Returns how many committed slots from `head` are readable, refreshing
  /// `cached_tail` when the cached view is empty, out of range, or short of
  /// `want`.
  #[inline]
  fn pop_avail(&self, head: u64, want: usize) -> usize {
    let need = (want as u64).min(self.ctx.cap);
    let mut avail = self.cached_tail.get().wrapping_sub(head);
    if avail < need || avail > self.ctx.cap {
      let tail = self.ctx.prod_tail().load(Ordering::Acquire);
      self.cached_tail.set(tail);
      avail = tail.wrapping_sub(head);
      if avail == 0 || avail > self.ctx.cap {
        return 0;
      }
    }
    avail as usize
  }

  /// Attempts to dequeue one element without blocking.
  #[inline]
  pub fn try_pop(&self) -> Option<T> {
    let head = self.ctx.cons_head().load(Ordering::Relaxed);
    if self.pop_avail(head, 1) == 0 {
      return None;
    }
    // SAFETY: producer published `tail > head` with `Release`, and consumer owns slot `head` exclusively.
    let val = unsafe { ptr::read(self.slot_ptr(head)) };
    self
      .ctx
      .cons_head()
      .store(head.wrapping_add(1), Ordering::Release);
    Some(val)
  }

  /// Pops up to `out_li.len()` items and returns how many were written.
  pub fn pop_batch(&self, out_li: &mut [MaybeUninit<T>]) -> usize {
    let want = out_li.len();
    if want == 0 {
      return 0;
    }
    let head = self.ctx.cons_head().load(Ordering::Relaxed);
    let take_cnt = self.pop_avail(head, want).min(want);
    if take_cnt == 0 {
      return 0;
    }
    for (offset, dst) in out_li.iter_mut().take(take_cnt).enumerate() {
      // SAFETY: producer published `take_cnt <= tail - head` committed slots with `Release`.
      let val = unsafe { ptr::read(self.slot_ptr(head.wrapping_add(offset as u64))) };
      dst.write(val);
    }
    self
      .ctx
      .cons_head()
      .store(head.wrapping_add(take_cnt as u64), Ordering::Release);
    take_cnt
  }
}

mod mpsc;
