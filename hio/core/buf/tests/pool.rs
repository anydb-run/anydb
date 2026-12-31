//! Behavior of the five-class arena pool under Tree Borrows and strict
//! provenance.

use core::mem::MaybeUninit;
#[cfg(all(target_os = "linux", not(miri)))]
use std::fs;
use std::rc::Rc;

use hio_buf::{ALIGN_4K, BufPool, PoolCfg, PooledBuf, SizeClass, page_byte};
use hio_trait::{IoBuf, IoBufMut, ReclaimHook, SetLen};

/// Writes `len` ascending bytes and exposes them.
fn fill_and_set(buf: &mut PooledBuf, len: usize, seed: u8) {
  assert!(len <= buf.cap());
  // SAFETY: the loop initializes exactly `len` bytes from the base, which
  // `set_len` publishes.
  for (idx, slot) in unsafe { buf.as_uninit() }.iter_mut().take(len).enumerate() {
    slot.write(seed.wrapping_add(idx as u8));
  }
  // SAFETY: the loop above initialized exactly `len` bytes from the base.
  unsafe { SetLen::set_len(buf, len) };
}

#[test]
fn size_class_and_align() {
  for (class, block_size, block_per_arena) in [
    (SizeClass::K1, 1024, 64),
    (SizeClass::K2, 2048, 64),
    (SizeClass::K4, 4096, 64),
    (SizeClass::K16, 16384, 32),
    (SizeClass::K64, 65536, 16),
  ] {
    assert_eq!(class.block_size(), block_size);
    assert_eq!(class.block_per_arena(), block_per_arena);
    assert_eq!(class.arena_byte_len(), block_size * block_per_arena);
    assert_eq!(class.arena_byte_len() % ALIGN_4K, 0);
    // Every arena spans a whole number of base pages, so a reclaim or a
    // `F_NOCACHE` transfer never cuts an arena in half.
    assert_eq!(
      class.arena_byte_len() % page_byte(),
      0,
      "{class:?} arena is not a whole base page"
    );
  }
  assert_eq!(SizeClass::for_size(0), None);
  assert_eq!(SizeClass::for_size(1), Some(SizeClass::K1));
  assert_eq!(SizeClass::for_size(1024), Some(SizeClass::K1));
  assert_eq!(SizeClass::for_size(1025), Some(SizeClass::K2));
  assert_eq!(SizeClass::for_size(4096), Some(SizeClass::K4));
  assert_eq!(SizeClass::for_size(16384), Some(SizeClass::K16));
  assert_eq!(SizeClass::for_size(16385), Some(SizeClass::K64));
  assert_eq!(SizeClass::for_size(65536), Some(SizeClass::K64));
  assert_eq!(SizeClass::for_size(65537), None);
  for (hint, class) in [
    (0, SizeClass::K1),
    (1, SizeClass::K1),
    (1024, SizeClass::K1),
    (1025, SizeClass::K2),
    (4096, SizeClass::K4),
    (16384, SizeClass::K16),
    (16385, SizeClass::K64),
    (65536, SizeClass::K64),
    (65537, SizeClass::K64),
    (usize::MAX, SizeClass::K64),
  ] {
    assert_eq!(SizeClass::for_hint(hint), class, "hint {hint}");
  }

  let pool = BufPool::new();
  assert!(pool.alloc_for(0).is_none());
  assert_eq!(pool.alloc_for(1).expect("K1 block").class(), SizeClass::K1);
  assert_eq!(
    pool.alloc_for(1024).expect("K1 block").class(),
    SizeClass::K1
  );
  assert_eq!(
    pool.alloc_for(1025).expect("K2 block").class(),
    SizeClass::K2
  );
  assert_eq!(
    pool.alloc_for(65536).expect("K64 block").class(),
    SizeClass::K64
  );
  assert!(pool.alloc_for(65537).is_none());

  for class in [SizeClass::K4, SizeClass::K16, SizeClass::K64] {
    let mut buf = pool.alloc(class);
    assert_eq!(buf.cap(), class.block_size());
    assert_eq!(buf.as_ptr() as usize % ALIGN_4K, 0);
    fill_and_set(&mut buf, 8, 1);
    assert_eq!(&*buf, &[1, 2, 3, 4, 5, 6, 7, 8][..]);
    let view: &mut [u8] = buf.as_mut();
    assert_eq!(view, &[1, 2, 3, 4, 5, 6, 7, 8][..]);

    let (raw, head, len) = buf.into_raw();
    assert_eq!(len, 8);
    assert_eq!(head as usize % ALIGN_4K, 0);
    // SAFETY: `raw` is the un-restored token of the buffer above.
    let back = unsafe { PooledBuf::from_raw(raw) };
    assert_eq!(&*back, &[1, 2, 3, 4, 5, 6, 7, 8][..]);
    assert_eq!(back.buf_cap(), class.block_size());

    let (raw, head_mut, cap) = back.into_raw_mut();
    assert_eq!(cap, class.block_size());
    assert!(!head_mut.is_null());
    // SAFETY: `raw` is the un-restored token of the buffer above.
    let back = unsafe { PooledBuf::from_raw(raw) };
    assert_eq!(back.len(), 8);
    assert_eq!(&*back, &[1, 2, 3, 4, 5, 6, 7, 8][..]);
  }
  assert!(format!("{:?}", pool.alloc(SizeClass::K1)).contains("K1"));
}

#[test]
fn freeze_and_multi_clone() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K2);
  fill_and_set(&mut buf, 5, b'a');
  let frozen = buf.freeze();
  assert_eq!(&*frozen, b"abcde");
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 1);

  let clone_a = frozen.clone();
  let clone_b = frozen.clone();
  let clone_c = frozen.clone();
  drop(clone_c);
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 1);
  drop(clone_b);
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 1);
  drop(clone_a);
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 1);
  drop(frozen);
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 0);

  let zero = pool.alloc(SizeClass::K1);
  assert_eq!(pool.live_block_cnt(SizeClass::K1), 1);
  let empty = zero.freeze();
  assert!(empty.is_empty());
  assert_eq!(pool.live_block_cnt(SizeClass::K1), 0);
  assert_eq!(pool.live_arena_cnt(SizeClass::K1), 1);
}

#[test]
fn drop_pool_before_buf() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K4);
  fill_and_set(&mut buf, 4, 1);
  let mut frozen_buf = pool.alloc(SizeClass::K2);
  fill_and_set(&mut frozen_buf, 3, 10);
  let frozen = frozen_buf.freeze();
  let copy = pool.clone();
  drop(pool);
  drop(copy);

  assert_eq!(buf[0], 1);
  buf.as_mut_slice()[1] = 99;
  assert_eq!(buf[1], 99);
  assert_eq!(&*frozen, &[10, 11, 12][..]);

  let clone = frozen.clone();
  drop(frozen);
  assert_eq!(&*clone, &[10, 11, 12][..]);
  // Both arenas are still mapped while their buffers live, and each one unmaps
  // as its last block returns to the vanished pool.
  drop(buf);
  drop(clone);
}

#[test]
fn orphan_raw_returns_block() {
  let pool = BufPool::new();
  let buf = pool.alloc(SizeClass::K16);
  let (raw, ..) = buf.into_raw();
  assert_eq!(pool.live_block_cnt(SizeClass::K16), 1);
  drop(raw);
  assert_eq!(pool.live_block_cnt(SizeClass::K16), 0);

  let buf = pool.alloc_for(2000).expect("K2 block");
  let (raw, ..) = buf.into_raw_mut();
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 1);
  drop(raw);
  assert_eq!(pool.live_block_cnt(SizeClass::K2), 0);
}

#[test]
fn avail_mask_spans_inline_and_overflow() {
  let pool = BufPool::new();
  let class = SizeClass::K1;
  let per_arena = class.block_per_arena();
  // One block past the 65th arena, so the inlined word (arenas 0..64) and the
  // first overflow word (arena 64 onward) both carry available bits.
  let want = per_arena * 65 + 1;
  let mut buf_li: Vec<PooledBuf> = (0..want).map(|_| pool.alloc(class)).collect();
  assert_eq!(pool.live_block_cnt(class), want);
  assert_eq!(pool.live_arena_cnt(class), 66);

  // The last block is the only one of arena 65; returning it flips that arena
  // from full to free, and the next allocation must find it through the
  // overflow word instead of opening arena 66.
  let last = buf_li.pop().expect("last block");
  let addr = last.as_ptr();
  drop(last);
  assert_eq!(pool.live_block_cnt(class), want - 1);
  let again = pool.alloc(class);
  assert_eq!(again.as_ptr(), addr);
  assert_eq!(pool.live_arena_cnt(class), 66);

  drop(buf_li);
  drop(again);
  assert_eq!(pool.live_block_cnt(class), 0);

  // Trimming clears the available bits of both mask words before unmapping.
  // The high-water mark starts at the 66-arena peak, so it needs a few ticks to
  // decay before the class may release every arena.
  let mut now_ns = 1_000_000_000u64;
  for _ in 0..16 {
    pool.trim_idle_rss(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(pool.live_arena_cnt(class), 0);
  assert_eq!(pool.total_arena_cnt(), 0);
  assert_eq!(pool.mapped_byte_cnt(), 0);
}

#[test]
fn drop_pool_after_alloc_keeps_blocks() {
  let pool = BufPool::new();
  let class = SizeClass::K1;
  let mut buf_li: Vec<PooledBuf> = (0..300).map(|_| pool.alloc(class)).collect();
  for (idx, buf) in buf_li.iter_mut().enumerate() {
    // SAFETY: only the first byte is written and then published.
    unsafe { buf.as_uninit()[0].write(idx as u8) };
    // SAFETY: the write above initialized exactly the first byte.
    unsafe { SetLen::set_len(buf, 1) };
  }
  let copy = pool.clone();
  drop(pool);
  drop(copy);
  for (idx, buf) in buf_li.iter().enumerate() {
    assert_eq!(buf[0], idx as u8);
  }
  // Returning every block after the last handle vanished unmaps each idle arena.
  drop(buf_li);
}

#[test]
fn burst_trim_and_reclaim_hook() {
  let burst = if cfg!(miri) { 64 } else { 1024 };
  let class_li = [SizeClass::K2, SizeClass::K64];
  let pool = BufPool::new();
  for class in class_li {
    let mut buf_li = Vec::with_capacity(burst);
    for _ in 0..burst {
      buf_li.push(pool.alloc(class));
    }
    assert_eq!(pool.live_block_cnt(class), burst);
    assert!(pool.live_arena_cnt(class) > 0);
    drop(buf_li);
    assert_eq!(pool.live_block_cnt(class), 0);
  }
  assert!(pool.mapped_byte_cnt() > 0);

  let hook: Rc<dyn ReclaimHook> = Rc::new(pool.clone());
  let mut now_ns = 1_000_000_000u64;
  for _ in 0..16 {
    hook.on_reclaim(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(pool.live_arena_cnt(SizeClass::K2), 0);
  assert_eq!(pool.live_arena_cnt(SizeClass::K64), 0);
  assert_eq!(pool.total_arena_cnt(), 0);
  assert_eq!(pool.mapped_byte_cnt(), 0);

  // A non-zero keep floor discards the resident pages in place instead of
  // unmapping the arena.
  let keep_cfg = PoolCfg::new().with_min_keep_arena(2).with_idle_tick_min(1);
  let kept = BufPool::with_cfg(keep_cfg);
  assert_eq!(kept.cfg().min_keep_arena(), 2);
  assert_eq!(kept.cfg().idle_tick_min(), 1);
  for class in class_li {
    let mut buf_li = Vec::with_capacity(burst);
    for _ in 0..burst {
      buf_li.push(kept.alloc(class));
    }
    drop(buf_li);
    let arena_cnt = kept.live_arena_cnt(class);
    assert!(arena_cnt > 0);
    let mut now_ns = 1_000_000_000u64;
    for _ in 0..16 {
      kept.trim_idle_rss(now_ns);
      now_ns += 1_000_000_000;
    }
    assert_eq!(kept.live_arena_cnt(class), arena_cnt.min(2));
    assert_eq!(kept.live_block_cnt(class), 0);
  }
  assert!(kept.mapped_byte_cnt() > 0);
}

/// A headroom arena kept for the steady high-water mark and already discarded
/// is not reported as reclaimable, so an idle loop can sleep indefinitely.
#[cfg(all(any(target_os = "linux", target_os = "macos", windows), not(miri)))]
#[test]
fn steady_headroom_arena_is_not_reported_reclaimable() {
  let pool = BufPool::with_cfg(PoolCfg::new().with_idle_tick_min(1));
  let class = SizeClass::K1;
  let mut buf_li: Vec<PooledBuf> = (0..65).map(|_| pool.alloc(class)).collect();
  assert_eq!(pool.live_arena_cnt(class), 2);
  // Returning the only block of the second arena leaves one live arena worth
  // of blocks plus a slack arena.
  drop(buf_li.pop().expect("65th block"));
  assert_eq!(pool.live_block_cnt(class), 64);

  // Two ticks converge the estimate, discard the slack arena in place and keep
  // both mappings: the slack arena is now part of the steady budget.
  let mut now_ns = 1_000_000_000u64;
  for _ in 0..2 {
    pool.trim_idle_rss(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(pool.live_arena_cnt(class), 2);
  assert_eq!(pool.trim_idle_rss(now_ns), 0);
  assert!(
    !pool.has_reclaim(),
    "steady headroom arena reported as reclaimable"
  );

  // Returning the remaining blocks drops the class to an empty but over-budget
  // state, so the arenas become reclaimable and a later pass unmaps them.
  drop(buf_li);
  assert!(pool.has_reclaim());
  now_ns += 1_000_000_000;
  for _ in 0..16 {
    pool.trim_idle_rss(now_ns);
    now_ns += 1_000_000_000;
    if pool.live_arena_cnt(class) == 0 {
      break;
    }
  }
  assert_eq!(pool.live_arena_cnt(class), 0);
  assert!(!pool.has_reclaim());
}

/// Resident byte count of this process.
#[cfg(all(target_os = "linux", not(miri)))]
fn resident_byte() -> usize {
  use libc::{_SC_PAGESIZE, sysconf};

  let statm = fs::read_to_string("/proc/self/statm").expect("read /proc/self/statm");
  let field = statm.split_whitespace().nth(1).expect("resident field");
  // POSIX guarantees `_SC_PAGESIZE` is a positive page size, no range check.
  // SAFETY: `_SC_PAGESIZE` queries the constant OS page size with no side effects.
  let page_byte = unsafe { sysconf(_SC_PAGESIZE) } as usize;
  field.parse::<usize>().expect("resident page count") * page_byte
}

/// Faults one page per 4 KB of `buf` without exposing the uninitialized bytes.
#[cfg(all(target_os = "linux", not(miri)))]
fn fault_all(buf: &mut PooledBuf) {
  // SAFETY: the block was just allocated with an empty visible prefix, so no
  // visible byte can be uninitialized.
  let uninit = unsafe { buf.as_uninit() };
  for slot in uninit.iter_mut().step_by(ALIGN_4K) {
    slot.write(1);
  }
  let last = buf.cap() - 1;
  // SAFETY: `last` stays inside the capacity and none of the writes is
  // published, so the visible prefix stays initialized.
  unsafe { buf.as_uninit()[last].write(1) };
}

#[cfg(all(target_os = "linux", not(miri)))]
#[test]
fn linux_rss_drops_on_trim() {
  const MB: usize = 1 << 20;

  // An idle pool unmaps its arenas, so the resident set follows the peak down.
  let pool = BufPool::with_cfg(PoolCfg::new().with_idle_tick_min(1));
  let mut buf_li = Vec::new();
  for _ in 0..512 {
    let mut buf = pool.alloc(SizeClass::K64);
    fault_all(&mut buf);
    buf_li.push(buf);
  }
  let rss_peak = resident_byte();
  drop(buf_li);
  let mut now_ns = 1_000_000_000u64;
  for _ in 0..16 {
    if pool.live_arena_cnt(SizeClass::K64) == 0 {
      break;
    }
    pool.trim_idle_rss(now_ns);
    now_ns += 1_000_000_000;
  }
  assert_eq!(pool.live_arena_cnt(SizeClass::K64), 0);
  let rss_after = resident_byte();
  assert!(
    rss_after + 16 * MB <= rss_peak,
    "resident bytes stayed at the peak: peak={rss_peak} after={rss_after}"
  );

  // A kept arena drops its resident pages in place, keeping the mapping.
  let kept = BufPool::with_cfg(PoolCfg::new().with_min_keep_arena(16).with_idle_tick_min(1));
  let mut buf_li = Vec::new();
  for _ in 0..256 {
    let mut buf = kept.alloc(SizeClass::K64);
    fault_all(&mut buf);
    buf_li.push(buf);
  }
  let rss_peak = resident_byte();
  drop(buf_li);
  let mut now_ns = 1_000_000_000u64;
  let mut rss_now = rss_peak;
  for _ in 0..8 {
    kept.trim_idle_rss(now_ns);
    now_ns += 1_000_000_000;
    rss_now = resident_byte();
    if rss_peak.saturating_sub(rss_now) >= 8 * MB {
      break;
    }
  }
  assert_eq!(kept.live_arena_cnt(SizeClass::K64), 16);
  assert!(
    rss_peak.saturating_sub(rss_now) >= 8 * MB,
    "resident bytes stayed resident: peak={rss_peak} now={rss_now}"
  );
}

#[test]
fn total_live_block_cnt_sums_every_class() {
  let pool = BufPool::new();
  assert_eq!(pool.total_live_block_cnt(), 0);
  let one = pool.alloc(SizeClass::K1);
  let two = pool.alloc(SizeClass::K4);
  assert_eq!(pool.total_live_block_cnt(), 2);
  drop(one);
  assert_eq!(pool.total_live_block_cnt(), 1);
  drop(two);
  assert_eq!(pool.total_live_block_cnt(), 0);
}

/// Whole-block views reach every offset while `len()` stays zero, which a
/// consumer keeping headroom or tailroom relies on.
#[test]
fn whole_block_view_addresses_any_offset_behind_zero_len() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K1);
  assert_eq!(buf.len(), 0);
  assert!(buf.as_slice().is_empty());

  const OFF: usize = 100;
  const BYTE: u8 = 0xA5;
  // SAFETY: the write only touches `OFF`, above the empty visible prefix.
  unsafe { buf.as_uninit_mut()[OFF].write(BYTE) };
  // SAFETY: the byte at `OFF` was initialized just above.
  assert_eq!(unsafe { buf.as_uninit()[OFF].assume_init() }, BYTE);
  assert_eq!(buf.len(), 0, "a whole-block write must not expose bytes");
  assert!(buf.as_slice().is_empty());

  let base = buf.as_ptr();
  assert_eq!(base, buf.as_mut_ptr().cast_const());
  // SAFETY: `base` addresses the live block owned by `buf`, and `OFF` stays
  // inside it.
  let at = unsafe { base.add(OFF) };
  // SAFETY: `at` names the byte initialized above.
  assert_eq!(unsafe { *at }, BYTE);
}

#[test]
fn open_mut_preserves_initialized_prefix_after_uninit_view() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K1);
  // Taint the block via an uninit view, then write an initialized prefix via SetLen.
  // SAFETY: only `0..4` is written and then published by `set_len`.
  let uninit = unsafe { buf.as_uninit_mut() };
  uninit[..4].copy_from_slice(&[
    MaybeUninit::new(0x11),
    MaybeUninit::new(0x22),
    MaybeUninit::new(0x33),
    MaybeUninit::new(0x44),
  ]);
  // SAFETY: the first 4 bytes were just initialized above.
  unsafe { SetLen::set_len(&mut buf, 4) };

  let tail = buf.open_mut(4, 8);
  assert_eq!(tail.len(), 8);
  assert_eq!(buf.as_slice()[..4], [0x11, 0x22, 0x33, 0x44]);
  assert_eq!(&buf.as_slice()[4..12], &[0u8; 8]);
}

#[test]
fn set_len_accepts_the_whole_block() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K1);
  let cap = buf.cap();
  fill_and_set(&mut buf, cap, 0);
  assert_eq!(buf.len(), cap);
  assert_eq!(buf.as_slice().len(), cap);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "length exceeds capacity")]
fn set_len_rejects_a_length_beyond_the_block() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K1);
  let over = buf.cap() + 1;
  // SAFETY: the assertion fires before the length reaches the packed field.
  unsafe { buf.set_len(over) };
}

#[test]
#[should_panic(expected = "exceeds buffer capacity")]
fn open_mut_panics_instead_of_truncating_need() {
  let pool = BufPool::new();
  let mut buf = pool.alloc(SizeClass::K1);
  let cap = buf.cap();
  let _ = buf.open_mut(cap - 4, 8);
}
