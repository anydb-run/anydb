//! Fixed pre-mapped shared-memory paged slab with even/odd seqlock snapshots.
//!
//! Designed for cross-process white-box tables (`openos` `ForeignWindowTable`,
//! `HostTelemetryTable`): slots live at immutable byte offsets within a fixed
//! pre-allocated region (no page unmapping or contraction), preventing remote
//! `SIGSEGV` faults. Lock-free `try_read_snapshot` validates both even/odd
//! sequence state and generation upper-bound retirement under Miri Tree Borrows.

use core::{
  cell::UnsafeCell,
  marker::PhantomData,
  mem::{MaybeUninit, align_of, forget, size_of},
  ptr::{self, NonNull},
  sync::atomic::{AtomicU8, AtomicU64, Ordering, fence},
};

use hio_trait::{ShmRegion, assert_align, assert_size};

use crate::{
  cast_aligned_const, cast_aligned_mut, elem_size_align,
  error::ShmError,
  layout_hash,
  shm_util::{CACHE_LINE_ALIGN, check_region_bound, payload_layout, region_align, region_base},
};

/// Shared magic tagging `ShmSlabHdr` (`"HIOSHMSL"` little-endian).
const SLAB_MAGIC: u64 = 0x4C53_4D48_534F_4951;
/// Header wire format version.
const SLAB_VERSION: u32 = 1;

/// Low 2-bit state tag: slot is free for allocation.
const TAG_FREE: u64 = 0;
/// Low 2-bit state tag (odd): writer holds exclusive mutation in progress.
const TAG_WRITING: u64 = 1;
/// Low 2-bit state tag (even): slot holds a consistent committed value.
pub const TAG_LIVE: u64 = 2;
/// Low 2-bit state tag: generation exhausted, slot permanently retired.
pub const TAG_RETIRED: u64 = 3;
/// Maximum 32-bit generation before permanent retirement blocks ABA wraparound.
pub const SHM_GEN_MAX: u32 = u32::MAX - 2;

const TAG_MASK: u64 = 0b11;

/// Plain shared-memory payload safe for machine-word atomic stores.
///
/// # Safety
///
/// An implementor must be `Copy` with no padding bytes, no pointers or
/// references, and every bit pattern must be a valid value. The snapshot writer
/// reads whole words from `&T`, so padding would make it assemble an integer
/// from uninitialized bytes; a reader must also never materialize an invalid
/// value from bytes written by a peer. `#[repr(C)]` structs whose fields pack
/// without padding can opt in, and the scalar/array implementations below cover
/// the common payloads.
pub unsafe trait ShmPlain: Copy {}

macro_rules! shm_plain_scalar {
  ($($ty:ty),* $(,)?) => {
    $(
      // SAFETY: every integer and float scalar has no padding and every bit
      // pattern is valid; `usize`/`isize` keep the peer's word width, so a
      // shared layout must not mix architectures.
      unsafe impl ShmPlain for $ty {}
    )*
  };
}

shm_plain_scalar!(
  u8, i8, u16, i16, u32, i32, u64, i64, u128, i128, usize, isize, f32, f64
);

// SAFETY: an array has no padding beyond its element type, and every element
// bit pattern is valid when the element type is `ShmPlain`.
unsafe impl<T: ShmPlain, const N: usize> ShmPlain for [T; N] {}

/// Shared header at byte offset 0 of a pre-mapped [`ShmPagedSlab`].
#[repr(C, align(128))]
pub struct ShmSlabHdr {
  /// Fixed magic constant.
  pub magic: u64,
  /// Format version.
  pub version: u32,
  /// Fingerprint covering `elem_size`, `elem_align`, `page_cnt` and `slot_per_page`.
  pub layout_hash: u64,
  /// Byte size of `T`.
  pub elem_size: u32,
  /// Byte alignment of `T`.
  pub elem_align: u32,
  /// Number of logical pages in the shared slab.
  pub page_cnt: u16,
  /// Slots per page.
  pub slot_per_page: u16,
  /// Byte offset to the advisory free bitmap word array.
  pub bitmap_off: u64,
  /// Byte offset to slot zero.
  pub slot_off: u64,
}

assert_align!(ShmSlabHdr, 128);
assert_size!(ShmSlabHdr, 128);

/// Compact 64-bit generation-tagged shared slot identifier.
#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ShmHandle(u64);

impl ShmHandle {
  /// Encodes `(page_idx, slot_idx, gen)` into a `ShmHandle`.
  #[inline]
  pub const fn new(page_idx: u16, slot_idx: u16, r#gen: u32) -> Self {
    let raw = ((page_idx as u64) << 48) | ((slot_idx as u64) << 32) | (r#gen as u64);
    Self(raw)
  }

  /// Logical page index (top 16 bits).
  #[inline]
  pub const fn page_idx(self) -> u16 {
    (self.0 >> 48) as u16
  }

  /// Slot index inside its page (bits 32..=47).
  #[inline]
  pub const fn slot_idx(self) -> u16 {
    (self.0 >> 32) as u16
  }

  /// Generation counter (low 32 bits).
  #[inline]
  pub const fn r#gen(self) -> u32 {
    self.0 as u32
  }

  /// Raw 64-bit encoding.
  #[inline]
  pub const fn to_u64(self) -> u64 {
    self.0
  }

  /// Decodes from a raw 64-bit handle word.
  #[inline]
  pub const fn from_u64(raw: u64) -> Self {
    Self(raw)
  }
}

/// Restores a slot to its pre-update `TAG_LIVE` generation if `update` unwinds.
///
/// The payload is only written after the guard is forgotten, so an unwinding
/// closure leaves the original bytes intact and the old handle stays valid.
struct WriteGuard<'a> {
  st_gen: &'a AtomicU64,
  live: u64,
}

impl Drop for WriteGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.st_gen.store(self.live, Ordering::Release);
  }
}

/// One slot holding the seqlock generation header and raw payload storage.
#[repr(C)]
struct ShmSlabSlot<T: ShmPlain> {
  /// Low 2 bits store `TAG_*`, top 32 bits store `gen`.
  pub state_gen: AtomicU64,
  /// Shared payload bytes updated and snapshotted via atomic word/byte loads.
  pub payload: UnsafeCell<T>,
}

/// Fixed-region shared-memory slab with lock-free seqlock snapshot reads.
///
/// Payload type `T` must implement [`ShmPlain`], so machine-word atomic stores
/// and snapshot loads never read uninitialized padding bytes.
pub struct ShmPagedSlab<'a, T: ShmPlain> {
  base: NonNull<u8>,
  page_cnt: u16,
  slot_per_page: u16,
  word_per_page: usize,
  bitmap_off: usize,
  slot_off: usize,
  _marker: PhantomData<(&'a (), T)>,
}

#[inline]
const fn pack_state(tag: u64, r#gen: u32) -> u64 {
  ((r#gen as u64) << 32) | (tag & TAG_MASK)
}

#[inline]
const fn unpack_state(word: u64) -> (u64, u32) {
  (word & TAG_MASK, (word >> 32) as u32)
}

fn compute_slab_hash(elem_size: u32, elem_align: u32, page_cnt: u16, slot_per_page: u16) -> u64 {
  layout_hash(&[
    elem_size,
    elem_align,
    u32::from(page_cnt),
    u32::from(slot_per_page),
    SLAB_VERSION,
  ])
}

/// Resolved slab geometry: `(word_per_page, bitmap_off, slot_off, req_align, total_byte_len)`.
type SlabGeometry = (usize, usize, usize, usize, usize);

/// Computes `(word_per_page, bitmap_off, slot_off, req_align, total_byte_len)`.
fn slab_geometry<T: ShmPlain>(page_cnt: u16, slot_per_page: u16) -> Result<SlabGeometry, ShmError> {
  if page_cnt == 0 || slot_per_page == 0 {
    return Err(ShmError::InvalidCap);
  }
  let _ = elem_size_align::<T>()?;
  let page_cnt_u = usize::from(page_cnt);
  let slot_cnt_u = usize::from(slot_per_page);
  let word_per_page = slot_cnt_u.div_ceil(u64::BITS as usize);
  let bitmap_off = size_of::<ShmSlabHdr>();
  let bitmap_byte_len = page_cnt_u
    .checked_mul(word_per_page)
    .and_then(|w| w.checked_mul(size_of::<AtomicU64>()))
    .ok_or(ShmError::InvalidCap)?;
  // `ShmSlabSlot` embeds an `AtomicU64`, so its own alignment already covers
  // the machine-word payload stores.
  let slot_align = align_of::<ShmSlabSlot<T>>();
  let req_align = region_align(slot_align);
  let slot_start = bitmap_off
    .checked_add(bitmap_byte_len)
    .ok_or(ShmError::InvalidCap)?;
  let total_slot_cnt = page_cnt_u
    .checked_mul(slot_cnt_u)
    .ok_or(ShmError::InvalidCap)?;
  let (slot_off, total) = payload_layout(
    slot_start,
    slot_align,
    total_slot_cnt,
    size_of::<ShmSlabSlot<T>>(),
  )?;
  Ok((word_per_page, bitmap_off, slot_off, req_align, total))
}

/// Atomically writes `val` bytes into `dst` using `AtomicU64`/`AtomicU8` stores.
///
/// Using atomic operations for payload writes prevents mixed atomic/non-atomic
/// data-race UB under Miri when paired with concurrent `try_read_snapshot`.
/// Every chunk is stored with `Release`: the chain anchors the `TAG_WRITING`
/// transition before the payload and orders each chunk before the next, so a
/// reader whose `state_gen` re-read is stale still cannot observe a mixed-field
/// snapshot. The caller's final `Release` store of `state_gen` then publishes
/// the complete payload.
#[inline]
unsafe fn write_payload_atomic<T: ShmPlain>(dst: *mut T, val: &T) {
  let len = size_of::<T>();
  let src = ptr::from_ref(val).cast::<u8>();
  let dst_u8 = dst.cast::<u8>();
  let mut off = 0usize;
  // The slot is aligned to at least `align_of::<AtomicU64>()` and the payload
  // starts at a slot base plus a whole number of words, so the word loop below
  // never needs an unaligned fallback.
  debug_assert!(
    dst_u8.addr().is_multiple_of(align_of::<AtomicU64>()),
    "slot payload must stay word-aligned for the atomic stores"
  );
  while off + size_of::<u64>() <= len {
    // SAFETY: `off + 8 <= len`, `src` is a readable `T` byte range.
    let word = unsafe { ptr::read_unaligned(src.add(off).cast::<u64>()) };
    // SAFETY: destination is 8-byte aligned and uniquely written under `TAG_WRITING`.
    let atom = unsafe { &*cast_aligned_const::<AtomicU64>(dst_u8.add(off).cast_const()) };
    atom.store(word, Ordering::Release);
    off += size_of::<u64>();
  }
  while off < len {
    // SAFETY: `off < len` inside `T`.
    let byte = unsafe { *src.add(off) };
    // SAFETY: `AtomicU8` has alignment 1 and covers byte `off` inside payload.
    let atom = unsafe { &*dst_u8.add(off).cast::<AtomicU8>() };
    atom.store(byte, Ordering::Release);
    off += 1;
  }
}

/// Atomically loads raw payload bytes into `MaybeUninit<T>` without calling
/// `assume_init()` before seqlock validation (`s1 == s2`).
///
/// The loads are `Relaxed`: the snapshot reader supplies the one `Acquire`
/// fence before re-reading the state word, which orders every payload load
/// before that re-read.
#[inline]
unsafe fn read_payload_atomic<T: ShmPlain>(src: *const T) -> MaybeUninit<T> {
  let len = size_of::<T>();
  let mut out = MaybeUninit::<T>::uninit();
  let dst = out.as_mut_ptr().cast::<u8>();
  let src_u8 = src.cast::<u8>();
  let mut off = 0usize;
  // See `write_payload_atomic`: the payload is word-aligned by construction.
  debug_assert!(
    src_u8.addr().is_multiple_of(align_of::<AtomicU64>()),
    "slot payload must stay word-aligned for the atomic loads"
  );
  while off + size_of::<u64>() <= len {
    // SAFETY: source is 8-byte aligned and remains mapped during snapshot read.
    let atom = unsafe { &*cast_aligned_const::<AtomicU64>(src_u8.add(off)) };
    let word = atom.load(Ordering::Relaxed);
    // SAFETY: `off + 8 <= len` inside `out`.
    unsafe { ptr::write_unaligned(dst.add(off).cast::<u64>(), word) };
    off += size_of::<u64>();
  }
  while off < len {
    // SAFETY: `AtomicU8` covers byte `off` inside mapped payload.
    let atom = unsafe { &*src_u8.add(off).cast::<AtomicU8>() };
    let byte = atom.load(Ordering::Relaxed);
    // SAFETY: `off < len` inside `out`.
    unsafe { *dst.add(off) = byte };
    off += 1;
  }
  out
}

impl<'a, T: ShmPlain> ShmPagedSlab<'a, T> {
  /// Returns exact byte count required for `page_cnt` pages of `slot_per_page` slots.
  pub fn required_byte_len(page_cnt: u16, slot_per_page: u16) -> Result<usize, ShmError> {
    let (_, _, _, _, total) = slab_geometry::<T>(page_cnt, slot_per_page)?;
    Ok(total)
  }

  /// Initializes a fresh shared slab inside `buf`.
  pub fn init_in_slice(
    buf: &'a mut [MaybeUninit<u8>],
    page_cnt: u16,
    slot_per_page: u16,
  ) -> Result<Self, ShmError> {
    // SAFETY: a slice's data pointer is never null, even when the slice is empty.
    let base = unsafe { NonNull::new_unchecked(buf.as_mut_ptr().cast::<u8>()) };
    // SAFETY: `buf` is uniquely borrowed across initialization.
    unsafe { Self::init_raw(base, buf.len(), page_cnt, slot_per_page) }
  }

  /// Initializes a fresh shared slab over a raw pre-mapped shared memory region.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must be exclusively writable during initialization
  /// and remain mapped for lifetime `'a`.
  pub unsafe fn init_raw(
    base: NonNull<u8>,
    byte_len: usize,
    page_cnt: u16,
    slot_per_page: u16,
  ) -> Result<Self, ShmError> {
    let (word_per_page, bitmap_off, slot_off, req_align, total) =
      slab_geometry::<T>(page_cnt, slot_per_page)?;
    check_region_bound(base, byte_len, req_align, total)?;
    let (elem_size, elem_align) = elem_size_align::<T>()?;
    let hdr = ShmSlabHdr {
      magic: SLAB_MAGIC,
      version: SLAB_VERSION,
      layout_hash: compute_slab_hash(elem_size, elem_align, page_cnt, slot_per_page),
      elem_size,
      elem_align,
      page_cnt,
      slot_per_page,
      bitmap_off: bitmap_off as u64,
      slot_off: slot_off as u64,
    };
    // SAFETY: `base` is 128-byte aligned and sized cleanly for `ShmSlabHdr`.
    unsafe { ptr::write(cast_aligned_mut::<ShmSlabHdr>(base.as_ptr()), hdr) };

    let word_total = usize::from(page_cnt) * word_per_page;
    for w in 0..word_total {
      // SAFETY: bitmap words live at `[bitmap_off .. slot_off]`.
      let ptr =
        cast_aligned_mut::<AtomicU64>(unsafe { base.as_ptr().add(bitmap_off) }).wrapping_add(w);
      // SAFETY: initializing atomic word inside exclusively owned setup buffer.
      unsafe { ptr::write(ptr, AtomicU64::new(0)) };
    }
    let slab = Self {
      base,
      page_cnt,
      slot_per_page,
      word_per_page,
      bitmap_off,
      slot_off,
      _marker: PhantomData,
    };
    let slot_total = usize::from(page_cnt) * usize::from(slot_per_page);
    for idx in 0..slot_total {
      // SAFETY: initializing every slot header inside `[slot_off .. total]`.
      let s_ptr =
        unsafe { cast_aligned_mut::<ShmSlabSlot<T>>(base.as_ptr().add(slot_off)).add(idx) };
      // SAFETY: exclusive setup writes initial `TAG_FREE` state word and zeroed payload.
      unsafe {
        ptr::write(
          ptr::addr_of_mut!((*s_ptr).state_gen),
          AtomicU64::new(pack_state(TAG_FREE, 0)),
        );
        ptr::write_bytes((*s_ptr).payload.get().cast::<u8>(), 0, size_of::<T>());
      }
    }
    Ok(slab)
  }

  /// Attaches to an already-initialized shared slab region.
  ///
  /// # Safety
  ///
  /// `base..base + byte_len` must remain a live pre-mapped shared region for `'a`.
  pub unsafe fn attach_raw(base: NonNull<u8>, byte_len: usize) -> Result<Self, ShmError> {
    check_region_bound(base, byte_len, CACHE_LINE_ALIGN, size_of::<ShmSlabHdr>())?;
    // SAFETY: region meets minimum header size and 128-byte alignment.
    let hdr = cast_aligned_const::<ShmSlabHdr>(base.as_ptr().cast_const());
    // Snapshot every field with one volatile read each. A peer holding write
    // access to the mapping can rewrite the header at any moment, so every
    // check and the returned geometry must use this single stack copy instead
    // of re-reading shared memory (closes the attach-time TOCTOU window).
    // SAFETY: `hdr` addresses a readable `ShmSlabHdr` inside the mapping, and the
    // volatile reads touch only initialized fields, never struct padding.
    let (
      magic,
      version,
      layout_hash,
      elem_size,
      elem_align,
      page_cnt,
      slot_per_page,
      bitmap_off,
      slot_off,
    ) = unsafe {
      (
        ptr::read_volatile(&raw const (*hdr).magic),
        ptr::read_volatile(&raw const (*hdr).version),
        ptr::read_volatile(&raw const (*hdr).layout_hash),
        ptr::read_volatile(&raw const (*hdr).elem_size),
        ptr::read_volatile(&raw const (*hdr).elem_align),
        ptr::read_volatile(&raw const (*hdr).page_cnt),
        ptr::read_volatile(&raw const (*hdr).slot_per_page),
        ptr::read_volatile(&raw const (*hdr).bitmap_off),
        ptr::read_volatile(&raw const (*hdr).slot_off),
      )
    };
    if magic != SLAB_MAGIC {
      return Err(ShmError::BadMagic);
    }
    if version != SLAB_VERSION {
      return Err(ShmError::VersionMismatch);
    }
    let (word_per_page, exp_bmp_off, exp_slot_off, req_align, exp_total) =
      slab_geometry::<T>(page_cnt, slot_per_page)?;
    // Alignment is a property of `T`, not of the mapped length: reject it before
    // layout identity so a mismatched larger `T` reports `LayoutMismatch` even
    // when the region is also too small for it.
    if !base.addr().get().is_multiple_of(req_align) {
      return Err(ShmError::Unaligned);
    }
    let (exp_elem_size, exp_elem_align) = elem_size_align::<T>()?;
    if layout_hash != compute_slab_hash(exp_elem_size, exp_elem_align, page_cnt, slot_per_page)
      || elem_size != exp_elem_size
      || elem_align != exp_elem_align
      || bitmap_off != exp_bmp_off as u64
      || slot_off != exp_slot_off as u64
    {
      return Err(ShmError::LayoutMismatch);
    }
    if byte_len < exp_total {
      return Err(ShmError::BufferTooSmall);
    }
    Ok(Self {
      base,
      page_cnt,
      slot_per_page,
      word_per_page,
      bitmap_off: exp_bmp_off,
      slot_off: exp_slot_off,
      _marker: PhantomData,
    })
  }

  /// Attaches to an already-initialized shared slab inside a [`ShmRegion`].
  ///
  /// # Safety
  ///
  /// The region must contain a validly initialized [`ShmPagedSlab<T>`] that
  /// stays mapped for lifetime `'a`.
  pub unsafe fn attach_shm<R: ShmRegion>(region: &'a R) -> Result<Self, ShmError> {
    let base = region_base(region)?;
    // SAFETY: the region exposes `region.len()` mapped bytes for `'a`.
    unsafe { Self::attach_raw(base, region.len()) }
  }

  /// Total capacity across all fixed pages (`page_cnt * slot_per_page`).
  #[inline]
  pub const fn capacity(&self) -> usize {
    (self.page_cnt as usize) * (self.slot_per_page as usize)
  }

  #[inline]
  fn slot_ptr(&self, page_idx: u16, slot_idx: u16) -> *const ShmSlabSlot<T> {
    let flat = usize::from(page_idx) * usize::from(self.slot_per_page) + usize::from(slot_idx);
    // SAFETY: callers validate bounds against `page_cnt` and `slot_per_page`.
    unsafe {
      cast_aligned_const::<ShmSlabSlot<T>>(self.base.as_ptr().add(self.slot_off).cast_const())
        .add(flat)
    }
  }

  #[inline]
  fn bitmap_word(&self, page_idx: u16, word_idx: usize) -> &AtomicU64 {
    let flat = usize::from(page_idx) * self.word_per_page + word_idx;
    // SAFETY: bounds match `page_cnt * word_per_page` validated during init/attach.
    unsafe {
      &*cast_aligned_const::<AtomicU64>(self.base.as_ptr().add(self.bitmap_off).cast_const())
        .add(flat)
    }
  }

  #[inline]
  fn bitmap_bit(&self, page_idx: u16, slot_idx: u16) -> bool {
    let idx = usize::from(slot_idx);
    let word = self.bitmap_word(page_idx, idx / 64);
    word.load(Ordering::Acquire) & (1u64 << (idx % 64)) != 0
  }

  /// Re-sets the advisory bit of a visibly live slot whose late `free` cleared it.
  #[inline]
  fn repair_bitmap(&self, page_idx: u16, slot_idx: u16, state: u64) {
    if unpack_state(state).0 == TAG_LIVE && !self.bitmap_bit(page_idx, slot_idx) {
      self.set_bitmap_bit(page_idx, slot_idx, true);
    }
  }

  #[inline]
  fn set_bitmap_bit(&self, page_idx: u16, slot_idx: u16, occupied: bool) {
    let idx = usize::from(slot_idx);
    let word = self.bitmap_word(page_idx, idx / 64);
    let bit = 1u64 << (idx % 64);
    if occupied {
      word.fetch_or(bit, Ordering::Release);
    } else {
      word.fetch_and(!bit, Ordering::Release);
    }
  }

  #[inline]
  fn try_claim_slot(&self, p: u16, s: u16, val: &T) -> Option<ShmHandle> {
    let slot = self.slot_ptr(p, s);
    // SAFETY: `(p, s)` lies within valid slab bounds.
    let st_gen = unsafe { &(*slot).state_gen };
    let cur = st_gen.load(Ordering::Acquire);
    let (tag, cur_gen) = unpack_state(cur);
    if tag != TAG_FREE {
      // The bitmap fast path may probe a live slot whose advisory bit a late
      // `free` cleared; restore it so the fast path converges.
      self.repair_bitmap(p, s, cur);
      return None;
    }
    if cur_gen >= SHM_GEN_MAX {
      return None;
    }
    let next_gen = cur_gen + 1;
    let writing = pack_state(TAG_WRITING, next_gen);
    match st_gen.compare_exchange(cur, writing, Ordering::AcqRel, Ordering::Acquire) {
      Ok(_) => {
        self.set_bitmap_bit(p, s, true);
        // SAFETY: slot transitioned exclusively from `TAG_FREE` to `TAG_WRITING`.
        unsafe { write_payload_atomic((*slot).payload.get(), val) };
        // The `Release` store orders every payload store above, so no separate
        // release fence is needed before the commit.
        st_gen.store(pack_state(TAG_LIVE, next_gen), Ordering::Release);
        Some(ShmHandle::new(p, s, next_gen))
      }
      Err(now) => {
        self.repair_bitmap(p, s, now);
        None
      }
    }
  }

  /// Allocates a free slot, writes `val`, commits `TAG_LIVE` and returns its handle.
  ///
  /// Fast path scans the per-page advisory occupancy bitmap word by word; a
  /// failed claim repairs a bit that a late `free` cleared, and a linear
  /// fallback guarantees no genuinely free slot is missed.
  pub fn alloc(&self, val: T) -> Result<ShmHandle, ShmError> {
    for p in 0..self.page_cnt {
      for w in 0..self.word_per_page {
        let occ = self.bitmap_word(p, w).load(Ordering::Acquire);
        let mut free_mask = !occ;
        while free_mask != 0 {
          let bit = free_mask.trailing_zeros() as usize;
          free_mask &= free_mask - 1;
          let s_idx = w * 64 + bit;
          if s_idx >= usize::from(self.slot_per_page) {
            break;
          }
          if let Some(h) = self.try_claim_slot(p, s_idx as u16, &val) {
            return Ok(h);
          }
        }
      }
    }
    // Fallback linear pass in case a concurrent `alloc` observed a lag before `free` cleared a bit.
    for p in 0..self.page_cnt {
      for s in 0..self.slot_per_page {
        if let Some(h) = self.try_claim_slot(p, s, &val) {
          return Ok(h);
        }
      }
    }
    Err(ShmError::SlabFull)
  }

  /// Updates an active `handle` in place under an odd `TAG_WRITING` guard and
  /// returns the refreshed handle.
  ///
  /// Returns [`ShmError::HandleStale`] when the handle's generation no longer
  /// matches the live slot (it was freed, updated by another writer, or the
  /// generation advanced past it). An unwinding `f` restores the slot to its
  /// pre-update live state, so the payload and the old handle stay valid.
  pub fn update(&self, handle: ShmHandle, f: impl FnOnce(&mut T)) -> Result<ShmHandle, ShmError> {
    let p = handle.page_idx();
    let s = handle.slot_idx();
    if p >= self.page_cnt || s >= self.slot_per_page {
      return Err(ShmError::InvalidCap);
    }
    let slot = self.slot_ptr(p, s);
    // SAFETY: bounds verified above.
    let st_gen = unsafe { &(*slot).state_gen };
    let expected = pack_state(TAG_LIVE, handle.r#gen());
    let cur_gen = handle.r#gen();
    if cur_gen >= SHM_GEN_MAX - 1 {
      return Err(ShmError::SlabFull);
    }
    let writing = pack_state(TAG_WRITING, cur_gen + 1);
    st_gen
      .compare_exchange(expected, writing, Ordering::AcqRel, Ordering::Acquire)
      .map_err(|_| ShmError::HandleStale)?;

    // Restores `expected` if `f` unwinds: the payload is still untouched.
    let guard = WriteGuard {
      st_gen,
      live: expected,
    };
    // SAFETY: slot transitioned exclusively from `TAG_LIVE` to `TAG_WRITING`, so payload is initialized.
    let mut local = unsafe { read_payload_atomic((*slot).payload.get()).assume_init() };
    f(&mut local);
    forget(guard);
    // SAFETY: writing mutated value via atomic stores before publishing `TAG_LIVE`.
    unsafe { write_payload_atomic((*slot).payload.get(), &local) };
    let committed_gen = cur_gen + 2;
    // The `Release` store publishes the rewritten payload without a fence.
    st_gen.store(pack_state(TAG_LIVE, committed_gen), Ordering::Release);
    Ok(ShmHandle::new(p, s, committed_gen))
  }

  /// Releases or permanently retires `handle`. Returns `false` if `handle` is stale.
  pub fn free(&self, handle: ShmHandle) -> bool {
    let p = handle.page_idx();
    let s = handle.slot_idx();
    if p >= self.page_cnt || s >= self.slot_per_page {
      return false;
    }
    let slot = self.slot_ptr(p, s);
    // SAFETY: bounds verified above.
    let st_gen = unsafe { &(*slot).state_gen };
    let expected = pack_state(TAG_LIVE, handle.r#gen());
    let next_state = if handle.r#gen() >= SHM_GEN_MAX {
      pack_state(TAG_RETIRED, SHM_GEN_MAX)
    } else {
      pack_state(TAG_FREE, handle.r#gen())
    };
    if st_gen
      .compare_exchange(expected, next_state, Ordering::AcqRel, Ordering::Acquire)
      .is_err()
    {
      return false;
    }
    if next_state & TAG_MASK == TAG_FREE {
      self.set_bitmap_bit(p, s, false);
    }
    true
  }

  /// Lock-free atomic snapshot read of `handle` validated against odd/even seqlock & generation.
  ///
  /// Returns `None` for a stale handle (freed, retired, or generation mismatch),
  /// an out-of-range handle, or a snapshot that a concurrent update disturbed.
  pub fn try_read_snapshot(&self, handle: ShmHandle) -> Option<T> {
    let p = handle.page_idx();
    let s = handle.slot_idx();
    if p >= self.page_cnt || s >= self.slot_per_page {
      return None;
    }
    let slot = self.slot_ptr(p, s);
    // SAFETY: bounds verified above.
    let st_gen = unsafe { &(*slot).state_gen };
    let s1 = st_gen.load(Ordering::Acquire);
    let (tag, gen_v) = unpack_state(s1);
    if tag != TAG_LIVE || gen_v != handle.r#gen() {
      return None;
    }
    // SAFETY: payload reads use relaxed atomic loads into `MaybeUninit<T>`.
    // The `Acquire` fence below orders every one of those loads before the
    // `s2` re-read; an `Acquire` load alone would only order later accesses,
    // not the payload loads that already happened.
    let out = unsafe { read_payload_atomic((*slot).payload.get()) };
    fence(Ordering::Acquire);
    let s2 = st_gen.load(Ordering::Relaxed);
    if s1 == s2 {
      // SAFETY: `s1 == s2 == TAG_LIVE` proves no concurrent write touched the payload during read.
      Some(unsafe { out.assume_init() })
    } else {
      None
    }
  }

  /// Iterates over every currently stable `TAG_LIVE` slot snapshot.
  pub fn for_each_live(&self, mut f: impl FnMut(ShmHandle, T)) {
    for p in 0..self.page_cnt {
      for s in 0..self.slot_per_page {
        let slot = self.slot_ptr(p, s);
        // SAFETY: `(p, s)` lies within valid slab bounds.
        let s1 = unsafe { &(*slot).state_gen }.load(Ordering::Acquire);
        let (tag, gen_v) = unpack_state(s1);
        if tag != TAG_LIVE {
          continue;
        }
        let handle = ShmHandle::new(p, s, gen_v);
        if let Some(val) = self.try_read_snapshot(handle) {
          f(handle, val);
        }
      }
    }
  }
}
