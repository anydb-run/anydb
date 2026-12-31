//! Dual-address-space and concurrent tests for `ShmSpscRing` and `ShmMpscRing`.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives real producer, consumer and parker threads across cores"
)]
use core::{mem::MaybeUninit, ptr::NonNull};
use std::{
  alloc::{Layout, alloc_zeroed, dealloc},
  sync::Arc,
  thread,
};

use hio_queue::{ShmError, ShmMpscRing, ShmSpscRing};

struct AlignedMem {
  ptr: NonNull<u8>,
  layout: Layout,
}

impl AlignedMem {
  fn new(len: usize) -> Self {
    let aligned_len = len.max(128).next_multiple_of(128);
    let layout = Layout::from_size_align(aligned_len, 128).expect("valid 128B layout");
    // SAFETY: `aligned_len > 0` matches `layout` for `alloc_zeroed`.
    let raw = unsafe { alloc_zeroed(layout) };
    let ptr = NonNull::new(raw).expect("allocation failed");
    Self { ptr, layout }
  }
}

impl Drop for AlignedMem {
  fn drop(&mut self) {
    // SAFETY: `self.ptr` was allocated with `self.layout` inside `AlignedMem::new`.
    unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
  }
}

// SAFETY: tests partition producer and consumer threads across lock-free atomic ring operations.
unsafe impl Send for AlignedMem {}
// SAFETY: underlying lock-free rings expose only atomic synchronization on shared memory.
unsafe impl Sync for AlignedMem {}

#[repr(C, align(256))]
#[derive(Clone, Copy)]
struct OverAlignedElem([u8; 256]);

#[test]
fn spsc_backpressure_and_header_validation() {
  for cap in [1u32, 3, 64] {
    let need = ShmSpscRing::<u64>::required_byte_len(cap).expect("req bytes");
    let mem = AlignedMem::new(need);
    // SAFETY: `mem` owns `need` bytes uniquely for setup and single-threaded check.
    let ring =
      unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init spsc");

    for idx in 0..u64::from(cap) {
      ring.try_push(idx + 100).expect("within capacity");
    }
    assert!(ring.is_full());
    assert_eq!(ring.try_push(999), Err(999));

    for idx in 0..u64::from(cap) {
      assert_eq!(ring.try_pop(), Some(idx + 100));
    }
    assert!(ring.is_empty());
    assert_eq!(ring.try_pop(), None);

    // Reject layout fingerprint mismatch when re-attaching with different element size.
    // SAFETY: mapping stays valid while checking header validation error.
    let err = unsafe { ShmSpscRing::<u32>::attach_raw(mem.ptr, mem.layout.size()) }.err();
    assert_eq!(err, Some(ShmError::LayoutMismatch));
  }

  // Reject over-aligned element types (>128B) when base address is only 128B-aligned.
  let high_need = ShmSpscRing::<OverAlignedElem>::required_byte_len(2).expect("req overalign");
  let base_layout = Layout::from_size_align(high_need + 256, 256).expect("layout");
  // SAFETY: valid allocation shifted by +128 bytes so it is 128B-aligned but not 256B-aligned.
  let raw_base = unsafe { alloc_zeroed(base_layout) };
  // SAFETY: `+ 128` stays inside the `high_need + 256` allocation.
  let mis_raw = unsafe { raw_base.add(128) };
  let mis_ptr = NonNull::new(mis_raw).expect("nonnull");
  assert_eq!(
    // SAFETY: checking alignment rejection cleanly before any slot write.
    unsafe { ShmSpscRing::<OverAlignedElem>::init_raw(mis_ptr, high_need, 2) }.err(),
    Some(ShmError::Unaligned)
  );
  // SAFETY: freeing exact original `raw_base`.
  unsafe { dealloc(raw_base, base_layout) };
}

#[test]
fn spsc_batch_and_concurrent_transfer() {
  let cap = 32u32;
  let need = ShmSpscRing::<u64>::required_byte_len(cap).expect("req bytes");
  let mem = Arc::new(AlignedMem::new(need));
  // SAFETY: exclusive setup prior to spawning worker threads.
  let _init =
    unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init");

  let total = 200u64;
  let mem_tx = Arc::clone(&mem);
  let tx_h = thread::spawn(move || {
    // SAFETY: shared region stays alive via `Arc<AlignedMem>` across both threads.
    let tx = unsafe { ShmSpscRing::<u64>::attach_raw(mem_tx.ptr, mem_tx.layout.size()) }
      .expect("attach tx");
    let batch = [10u64, 20, 30, 40];
    let pushed = tx.push_batch(&batch);
    assert_eq!(pushed, 4);
    for seq in 0..total {
      while tx.try_push(seq).is_err() {
        thread::yield_now();
      }
    }
  });

  // SAFETY: consumer attaches independently to same shared backing region.
  let rx =
    unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.layout.size()) }.expect("attach rx");
  let mut batch_out = [MaybeUninit::<u64>::uninit(); 4];
  let mut got_batch = 0usize;
  while got_batch < 4 {
    got_batch += rx.pop_batch(&mut batch_out[got_batch..]);
    if got_batch < 4 {
      thread::yield_now();
    }
  }
  for (idx, expect) in [10u64, 20, 30, 40].into_iter().enumerate() {
    // SAFETY: `got_batch == 4` proves first 4 slots are initialized.
    assert_eq!(unsafe { batch_out[idx].assume_init() }, expect);
  }
  for seq in 0..total {
    loop {
      if let Some(v) = rx.try_pop() {
        assert_eq!(v, seq);
        break;
      }
      thread::yield_now();
    }
  }
  tx_h.join().expect("tx thread");
}

#[test]
fn mpsc_concurrent_producer() {
  let cap = 64u32;
  let need = ShmMpscRing::<u64>::required_byte_len(cap).expect("req bytes");
  let mem = Arc::new(AlignedMem::new(need));
  // SAFETY: exclusive setup prior to spawning threads.
  let _init =
    unsafe { ShmMpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init mpsc");

  let thread_cnt = 4u64;
  let per_thread = 100u64;
  let mut join_li = Vec::new();
  for tid in 0..thread_cnt {
    let mem_c = Arc::clone(&mem);
    join_li.push(thread::spawn(move || {
      // SAFETY: backing buffer remains mapped for the thread lifetime.
      let tx = unsafe { ShmMpscRing::<u64>::attach_raw(mem_c.ptr, mem_c.layout.size()) }
        .expect("attach mpsc");
      for idx in 0..per_thread {
        let val = tid * 10_000 + idx + 1;
        while tx.try_push(val).is_err() {
          thread::yield_now();
        }
      }
    }));
  }

  // SAFETY: single consumer attaches cleanly to initialized MPSC ring.
  let rx =
    unsafe { ShmMpscRing::<u64>::attach_raw(mem.ptr, mem.layout.size()) }.expect("attach rx");
  let expect_cnt = (thread_cnt * per_thread) as usize;
  let mut seen = 0usize;
  let mut sum = 0u64;
  while seen < expect_cnt {
    if let Some(v) = rx.try_pop() {
      sum += v;
      seen += 1;
    } else {
      thread::yield_now();
    }
  }
  for j in join_li {
    j.join().expect("producer");
  }
  let mut expect_sum = 0u64;
  for tid in 0..thread_cnt {
    for idx in 0..per_thread {
      expect_sum += tid * 10_000 + idx + 1;
    }
  }
  assert_eq!(sum, expect_sum);
}

#[cfg(all(unix, not(miri)))]
#[test]
fn spsc_and_mpsc_distinct_virtual_mapping() {
  use core::ptr;
  use std::{
    env,
    fs::{OpenOptions, remove_file},
    os::fd::AsRawFd,
    process,
  };

  use libc::{MAP_FAILED, MAP_SHARED, PROT_READ, PROT_WRITE, mmap, munmap};

  let cap = 16u32;
  let need_spsc = ShmSpscRing::<u64>::required_byte_len(cap).expect("req spsc");
  let need_mpsc = ShmMpscRing::<u64>::required_byte_len(cap).expect("req mpsc");
  let map_len = need_spsc.max(need_mpsc).next_multiple_of(4096);
  let path = env::temp_dir().join(format!("hio_queue_dual_mmap_{}", process::id()));
  let file = OpenOptions::new()
    .read(true)
    .write(true)
    .create(true)
    .truncate(true)
    .open(&path)
    .expect("open shm backing");
  file.set_len(map_len as u64).expect("set_len");

  // SAFETY: maps shared file descriptor twice to get two independent virtual base pointers.
  let ptr_a = unsafe {
    mmap(
      ptr::null_mut(),
      map_len,
      PROT_READ | PROT_WRITE,
      MAP_SHARED,
      file.as_raw_fd(),
      0,
    )
  };
  assert_ne!(ptr_a, MAP_FAILED);
  // SAFETY: second shared mapping yields a distinct virtual address for consumer side.
  let ptr_b = unsafe {
    mmap(
      ptr::null_mut(),
      map_len,
      PROT_READ | PROT_WRITE,
      MAP_SHARED,
      file.as_raw_fd(),
      0,
    )
  };
  assert_ne!(ptr_b, MAP_FAILED);
  assert_ne!(ptr_a, ptr_b);

  let base_a = NonNull::new(ptr_a.cast::<u8>()).expect("non-null map a");
  let base_b = NonNull::new(ptr_b.cast::<u8>()).expect("non-null map b");

  // SAFETY: `base_a` maps `map_len` writable shared bytes page-aligned.
  let tx = unsafe { ShmSpscRing::<u64>::init_raw(base_a, map_len, cap) }.expect("init spsc");
  // SAFETY: `base_b` maps the exact same backing file at a distinct virtual address.
  let rx = unsafe { ShmSpscRing::<u64>::attach_raw(base_b, map_len) }.expect("attach spsc b");

  for v in 1..=10u64 {
    tx.try_push(v * 7).expect("push across VAs");
  }
  for v in 1..=10u64 {
    assert_eq!(rx.try_pop(), Some(v * 7));
  }

  // Re-initialize the same dual-mapped pages as `ShmMpscRing` and push/pop across distinct VAs.
  // SAFETY: prior SPSC ring dropped above; exclusive re-init over `base_a`.
  let mpsc_tx = unsafe { ShmMpscRing::<u64>::init_raw(base_a, map_len, cap) }.expect("init mpsc");
  // SAFETY: `base_b` maps the same shared pages at a distinct virtual address.
  let mpsc_rx = unsafe { ShmMpscRing::<u64>::attach_raw(base_b, map_len) }.expect("attach mpsc b");
  for v in 1..=10u64 {
    mpsc_tx.try_push(v * 11).expect("mpsc push across VAs");
  }
  for v in 1..=10u64 {
    assert_eq!(mpsc_rx.try_pop(), Some(v * 11));
  }

  // SAFETY: unmaps both mappings cleanly prior to unlinking temp file.
  unsafe {
    let _ = munmap(ptr_a, map_len);
    let _ = munmap(ptr_b, map_len);
  }
  let _ = remove_file(path);
}

#[test]
fn spsc_batch_refreshes_a_short_cached_peer_cursor() {
  let cap = 8u32;
  let need = ShmSpscRing::<u64>::required_byte_len(cap).expect("req bytes");
  let mem = AlignedMem::new(need);
  // SAFETY: `mem` owns `need` bytes exclusively for this single-threaded test.
  let ring =
    unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init spsc");

  // Leave the producer's cached head at zero while the consumer frees all five
  // pushed slots. The stale view reports only three free slots, so a batch of
  // eight must refresh the cursor instead of truncating to that view.
  for val in 0..5u64 {
    ring.try_push(val).expect("within capacity");
  }
  for val in 0..5u64 {
    assert_eq!(ring.try_pop(), Some(val));
  }
  assert_eq!(ring.push_batch(&[10, 11, 12, 13, 14, 15, 16, 17]), 8);

  // Now leave the consumer's cached tail at three with one readable slot while
  // the producer publishes five more: a batch of six must refresh the cursor.
  let mem = AlignedMem::new(need);
  // SAFETY: `mem` owns `need` bytes exclusively for this single-threaded test.
  let ring =
    unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init spsc");
  assert_eq!(ring.push_batch(&[1, 2, 3]), 3);
  assert_eq!(ring.pop_batch(&mut [MaybeUninit::uninit(); 2]), 2);
  assert_eq!(ring.push_batch(&[4, 5, 6, 7, 8]), 5);
  assert_eq!(ring.pop_batch(&mut [MaybeUninit::uninit(); 6]), 6);
  assert_eq!(ring.pop_batch(&mut [MaybeUninit::uninit(); 4]), 0);
}

#[test]
fn mpsc_capacity_below_buffer_cap_wraps_cleanly() {
  let cap = 3u32;
  let need = ShmMpscRing::<u64>::required_byte_len(cap).expect("req bytes");
  let mem = AlignedMem::new(need);
  // SAFETY: `mem` owns `need` bytes exclusively for this single-threaded test.
  let ring =
    unsafe { ShmMpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init mpsc");

  // A non-power-of-two capacity must still refuse the fourth element and wrap
  // across the skipped tail position without losing order.
  for round in 0..4u64 {
    for idx in 0..u64::from(cap) {
      ring.try_push(round * 10 + idx).expect("within capacity");
    }
    assert_eq!(ring.try_push(999), Err(999));
    for idx in 0..u64::from(cap) {
      assert_eq!(ring.try_pop(), Some(round * 10 + idx));
    }
    assert_eq!(ring.try_pop(), None);
  }
}

#[test]
fn spsc_attach_after_nonzero_cursor_sees_empty_before_push() {
  let cap = 8u32;
  let need = ShmSpscRing::<u64>::required_byte_len(cap).expect("req bytes");
  let mem = AlignedMem::new(need);
  // SAFETY: `mem` owns `need` bytes exclusively for initialization and single-thread setup.
  let tx =
    unsafe { ShmSpscRing::<u64>::init_raw(mem.ptr, mem.layout.size(), cap) }.expect("init spsc");

  for idx in 1..=3u64 {
    tx.try_push(idx).expect("warm push");
    assert_eq!(tx.try_pop(), Some(idx));
  }

  // A consumer attaching at a non-zero cursor (`head == tail == 3`) must observe
  // an empty ring instead of reading uninitialized slot memory past `head`.
  // SAFETY: `mem` outlives the attached view in this scope.
  let rx = unsafe { ShmSpscRing::<u64>::attach_raw(mem.ptr, mem.layout.size()) }.expect("attach");
  assert_eq!(rx.try_pop(), None);
  let mut batch_out = [MaybeUninit::<u64>::uninit(); 3];
  assert_eq!(rx.pop_batch(&mut batch_out), 0);

  for val in [11u64, 22, 33] {
    tx.try_push(val).expect("live push");
  }
  assert_eq!(rx.try_pop(), Some(11));
  assert_eq!(rx.pop_batch(&mut batch_out[..2]), 2);
  // SAFETY: `pop_batch` returned 2, initializing the first two elements.
  assert_eq!(unsafe { batch_out[0].assume_init() }, 22);
  // SAFETY: `pop_batch` returned 2, initializing the second element.
  assert_eq!(unsafe { batch_out[1].assume_init() }, 33);
  assert_eq!(rx.try_pop(), None);
}
