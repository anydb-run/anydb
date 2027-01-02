//! Header and cursor corruption cases for the shared ring attach path.

#![cfg(all(feature = "std", feature = "shm"))]
#![expect(
  clippy::disallowed_methods,
  reason = "the regression needs a real peer thread rewriting the mapped header"
)]

use core::{
  mem::MaybeUninit,
  ptr::NonNull,
  sync::atomic::{AtomicU64, Ordering},
};
use std::{
  alloc::{Layout, alloc_zeroed, dealloc},
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicU32},
  },
  thread,
};

use hio_queue::{
  __test_shm::{
    CONS_LINE_OFF, PROD_LINE_OFF, RING_MAGIC, RING_VERSION, ShmRingHdr, cast_aligned_const,
    cast_aligned_mut,
  },
  ShmError, ShmMpscRing, ShmSpscRing,
};

/// 128-byte aligned zero-initialized region, matching the ring's base contract.
struct Mem {
  ptr: NonNull<u8>,
  layout: Layout,
}

impl Mem {
  fn new(len: usize) -> Self {
    let len = len.max(128).next_multiple_of(128);
    let layout = Layout::from_size_align(len, 128).expect("valid 128B layout");
    // SAFETY: `len > 0` matches `layout` for `alloc_zeroed`.
    let ptr = NonNull::new(unsafe { alloc_zeroed(layout) }).expect("allocation failed");
    Self { ptr, layout }
  }

  fn len(&self) -> usize {
    self.layout.size()
  }

  fn hdr(&mut self) -> &mut ShmRingHdr {
    // SAFETY: the base is 128-byte aligned and covers the fixed header block.
    unsafe { &mut *cast_aligned_mut::<ShmRingHdr>(self.ptr.as_ptr()) }
  }

  /// `off` is either `PROD_LINE_OFF` or `CONS_LINE_OFF`, both 128-byte aligned.
  fn cursor(&self, off: usize) -> &AtomicU64 {
    // SAFETY: `off` stays inside the region and the cursor lines are aligned.
    unsafe { &*cast_aligned_const::<AtomicU64>(self.ptr.as_ptr().add(off)) }
  }
}

impl Drop for Mem {
  fn drop(&mut self) {
    // SAFETY: the pointer and layout come from `Mem::new`.
    unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
  }
}

/// Initializes an SPSC ring of `u64` in a fresh region and returns both.
fn spsc(cap: u32) -> (Mem, usize) {
  let need = ShmSpscRing::<u64>::required_byte_len(cap).expect("required bytes");
  let mem = Mem::new(need);
  // SAFETY: `mem` uniquely owns the region during setup.
  unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.len(), cap) }.expect("init");
  (mem, need)
}

#[test]
fn magic_version_and_kind_are_rejected() {
  let (mut mem, _) = spsc(4);

  mem.hdr().magic = !mem.hdr().magic;
  // SAFETY: the region stays mapped; only the header bytes changed.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }.err();
  assert_eq!(err, Some(ShmError::BadMagic), "flipped magic");

  mem.hdr().magic = RING_MAGIC;
  mem.hdr().version = RING_VERSION + 1;
  // SAFETY: the region stays mapped; only the header bytes changed.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }.err();
  assert_eq!(err, Some(ShmError::VersionMismatch), "bumped version");

  mem.hdr().version = RING_VERSION;
  // An SPSC region must not be attachable as MPSC, and vice versa.
  // SAFETY: the region stays mapped; the flavor tag alone changed.
  let err = unsafe { ShmMpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }.err();
  assert_eq!(err, Some(ShmError::KindMismatch), "spsc attached as mpsc");
}

#[test]
fn geometry_fields_are_revalidated() {
  let (mut mem, need) = spsc(4);

  mem.hdr().cap = 0;
  // SAFETY: the region stays mapped; only the header bytes changed.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }.err();
  assert_eq!(err, Some(ShmError::InvalidCap), "zero capacity");

  let (mut mem, need2) = spsc(4);
  let _ = need;
  mem.hdr().cap = 5;
  // SAFETY: the region stays mapped; only the header bytes changed.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }.err();
  assert_eq!(err, Some(ShmError::LayoutMismatch), "rewritten capacity");

  // One byte short of the geometry the header claims.
  let (mem, need3) = spsc(4);
  // SAFETY: the region stays mapped; the caller simply reports a shorter length.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, need3 - 1) }.err();
  assert_eq!(err, Some(ShmError::BufferTooSmall), "truncated region");
  let _ = need2;
}

#[test]
fn misaligned_base_is_rejected_before_the_header_is_read() {
  let (mem, need) = spsc(4);
  let wide = Mem::new(need + 128);
  // SAFETY: `wide` owns at least `need` bytes past the shifted base.
  let shifted = unsafe { wide.ptr.as_ptr().add(8) };
  // SAFETY: `shifted` points inside `wide` and is only used for the check.
  let base = unsafe { NonNull::new_unchecked(shifted) };
  // SAFETY: the region is mapped; the base is simply not 128-byte aligned.
  let err = unsafe { ShmSpscRing::<u64>::attach_raw(base, need) }.err();
  assert_eq!(err, Some(ShmError::Unaligned), "misaligned base");
  drop(mem);
}

#[test]
fn forged_cursors_stay_within_capacity() {
  let cap = 8u32;
  let (mem, _) = spsc(cap);
  let forged = [0u64, 1, u64::MAX - 1, u64::MAX, u64::from(cap) * 3];
  for &head in &forged {
    for &tail in &forged {
      mem.cursor(CONS_LINE_OFF).store(head, Ordering::Release);
      mem.cursor(PROD_LINE_OFF).store(tail, Ordering::Release);
      // SAFETY: the region is mapped and single-threaded here.
      let ring = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }
        .expect("attach tolerates forged cursors");
      assert!(
        ring.len() <= ring.cap(),
        "len clamped for head={head} tail={tail}"
      );
      let _ = ring.is_empty();
      assert_eq!(ring.is_full(), ring.len() >= ring.cap());
      let _ = ring.try_pop();
      let _ = ring.try_push(7);
      let _ = ring.push_batch(&[8, 9]);
      let _ = ring.pop_batch(&mut Vec::new());
    }
  }

  let need = ShmMpscRing::<u64>::required_byte_len(cap).expect("required bytes");
  let mem = Mem::new(need);
  // SAFETY: `mem` uniquely owns the region during setup.
  unsafe { ShmMpscRing::<u64>::init_raw(mem.ptr, mem.len(), cap) }.expect("init mpsc");
  mem.cursor(CONS_LINE_OFF).store(0, Ordering::Release);
  mem.cursor(PROD_LINE_OFF).store(u64::MAX, Ordering::Release);
  // SAFETY: the region is mapped; the forged tail only exercises the refusal path.
  let ring = unsafe { ShmMpscRing::<u64>::attach_raw(mem.ptr, mem.len()) }
    .expect("attach tolerates a forged tail");
  assert!(ring.len() <= ring.cap());
  assert!(matches!(ring.try_push(1), Err(1)));
}

#[cfg(not(miri))]
fn flip_cap_thread(
  base_addr: usize,
  legal: u32,
  amplified: u32,
) -> (Arc<AtomicBool>, thread::JoinHandle<()>) {
  const CAP_OFF: usize = core::mem::offset_of!(ShmRingHdr, cap);
  const _: () = assert!(CAP_OFF.is_multiple_of(core::mem::align_of::<AtomicU32>()));
  let stop = Arc::new(AtomicBool::new(false));
  let handle = {
    let stop = Arc::clone(&stop);
    thread::spawn(move || {
      // SAFETY: `cap` is a 4-byte `u32` field at `CAP_OFF` inside the 128-byte aligned mapping.
      let cap = unsafe {
        &*(base_addr as *const AtomicU32).add(CAP_OFF / core::mem::size_of::<AtomicU32>())
      };
      let mut amplified_now = false;
      while !stop.load(Ordering::Relaxed) {
        cap.store(
          if amplified_now { amplified } else { legal },
          Ordering::Relaxed,
        );
        amplified_now = !amplified_now;
      }
      cap.store(legal, Ordering::Release);
    })
  };
  (stop, handle)
}

#[cfg(not(miri))]
#[test]
fn concurrent_cap_flip_never_escapes_validated_capacity() {
  const LEGAL_CAP: u32 = 4;
  const AMPLIFIED_CAP: u32 = 1 << 20;
  let (mem, _) = spsc(LEGAL_CAP);
  let (stop, writer) = flip_cap_thread(mem.ptr.as_ptr() as usize, LEGAL_CAP, AMPLIFIED_CAP);

  for _ in 0..10_000 {
    // SAFETY: the mapping stays live across the loop.
    match unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.len()) } {
      Ok(ring) => {
        assert_eq!(ring.cap(), LEGAL_CAP, "amplified capacity escaped attach");
        assert!(ring.len() <= ring.cap());
        let _ = ring.try_pop();
        let _ = ring.try_push(1);
        let _ = ring.pop_batch(&mut [MaybeUninit::uninit(); 2]);
      }
      Err(err) => assert!(
        matches!(err, ShmError::LayoutMismatch | ShmError::BufferTooSmall),
        "unexpected rejection: {err:?}"
      ),
    }
  }

  stop.store(true, Ordering::Relaxed);
  writer.join().expect("cap flip thread");
}

#[cfg(not(miri))]
#[test]
fn concurrent_mpsc_cap_flip_never_escapes_validated_capacity() {
  const LEGAL_CAP: u32 = 4;
  const AMPLIFIED_CAP: u32 = 1 << 20;
  let need = ShmMpscRing::<u64>::required_byte_len(LEGAL_CAP).expect("required bytes");
  let mem = Mem::new(need);
  // SAFETY: `mem` uniquely owns the region during setup.
  unsafe { ShmMpscRing::<u64>::init_raw(mem.ptr, mem.len(), LEGAL_CAP) }.expect("init mpsc");
  let (stop, writer) = flip_cap_thread(mem.ptr.as_ptr() as usize, LEGAL_CAP, AMPLIFIED_CAP);

  for _ in 0..10_000 {
    // SAFETY: the mapping stays live across the loop.
    match unsafe { ShmMpscRing::<u64>::attach_raw(mem.ptr, mem.len()) } {
      Ok(ring) => {
        assert_eq!(ring.cap(), LEGAL_CAP, "amplified capacity escaped attach");
        assert!(ring.len() <= ring.cap());
        let _ = ring.try_pop();
        let _ = ring.try_push(1);
      }
      Err(err) => assert!(
        matches!(err, ShmError::LayoutMismatch | ShmError::BufferTooSmall),
        "unexpected rejection: {err:?}"
      ),
    }
  }

  stop.store(true, Ordering::Relaxed);
  writer.join().expect("cap flip thread");
}
