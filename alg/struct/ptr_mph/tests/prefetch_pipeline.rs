//! Parity and zero-allocation checks for the software prefetch lookup pipelines.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  hint::black_box,
};

use ptr_mph::{DEFAULT_BATCH_WINDOW, DEFAULT_STREAM_WINDOW, PtrMph, PtrMphRef};

thread_local! {
  static ARMED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

// SAFETY: every request is forwarded unchanged to the system allocator.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ARMED.with(|armed| {
      if armed.get() {
        ALLOC_COUNT.with(|count| count.set(count.get() + 1));
      }
    });
    // SAFETY: `layout` is forwarded unchanged from the caller.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` and `layout` originate from a matching allocation request.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

/// Counts heap allocations performed on the current thread while `f` runs.
fn count_allocations<T>(f: impl FnOnce() -> T) -> (T, usize) {
  ALLOC_COUNT.with(|count| count.set(0));
  ARMED.with(|armed| armed.set(true));
  let out = f();
  ARMED.with(|armed| armed.set(false));
  (out, ALLOC_COUNT.with(|count| count.get()))
}

fn gen_hashes(count: usize, seed: u64) -> Vec<u64> {
  let mut out = Vec::with_capacity(count);
  let mut x = seed;
  for i in 0..count {
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    out.push(x.wrapping_add(i as u64));
  }
  out
}

fn build_view(count: usize, seed: u64) -> (Vec<u64>, PtrMph, Vec<u8>) {
  let hash_li = gen_hashes(count, seed);
  let mph = PtrMph::from_hashes(&hash_li).expect("build table");
  let raw = mph.to_bytes();
  (hash_li, mph, raw)
}

fn check_batch<const W: usize>(view: &PtrMphRef<'_>, queries: &[u64], want: &[usize]) {
  let mut out = vec![usize::MAX; queries.len()];
  view.index_batch_window::<W>(queries, &mut out);
  assert_eq!(out.as_slice(), want, "batch mismatch for window {W}");
}

fn check_stream<const W: usize>(view: &PtrMphRef<'_>, queries: &[u64], want: &[usize]) {
  let collected: Vec<usize> = view
    .index_stream_window::<W, _>(queries.iter().copied())
    .collect();
  assert_eq!(collected.as_slice(), want, "stream mismatch for window {W}");

  let folded = view
    .index_stream_window::<W, _>(queries.iter().copied())
    .fold(Vec::with_capacity(want.len()), |mut acc, slot| {
      acc.push(slot);
      acc
    });
  assert_eq!(
    folded.as_slice(),
    want,
    "stream fold mismatch for window {W}"
  );

  // Partially drain the ring buffer with `next()` before handing the rest to `fold()`.
  let mut stream = view.index_stream_window::<W, _>(queries.iter().copied());
  let mut combined = Vec::with_capacity(want.len());
  for _ in 0..want.len().min(3) {
    combined.push(stream.next().expect("prefetched stream item"));
  }
  let combined = stream.fold(combined, |mut acc, slot| {
    acc.push(slot);
    acc
  });
  assert_eq!(
    combined.as_slice(),
    want,
    "stream next/fold mismatch for window {W}"
  );
}

macro_rules! check_all_windows {
  ($check:ident, $view:expr, $queries:expr, $want:expr) => {
    $check::<0>($view, $queries, $want);
    $check::<1>($view, $queries, $want);
    $check::<2>($view, $queries, $want);
    $check::<3>($view, $queries, $want);
    $check::<4>($view, $queries, $want);
    $check::<5>($view, $queries, $want);
    $check::<15>($view, $queries, $want);
    $check::<16>($view, $queries, $want);
    $check::<17>($view, $queries, $want);
    $check::<31>($view, $queries, $want);
    $check::<32>($view, $queries, $want);
    $check::<64>($view, $queries, $want);
  };
}

#[test]
fn batch_and_stream_windows_match_single_key_lookups() {
  assert_eq!(DEFAULT_BATCH_WINDOW, 16);
  assert_eq!(DEFAULT_STREAM_WINDOW, 32);

  let (hash_li, mph, raw) = build_view(8_192, 0x243F_6A88_85A3_08D3);
  let view = PtrMphRef::from_bytes(&raw).expect("decode view");

  // Mix indexed keys with foreign hashes so overflow remapping is exercised as well.
  let mut sample = Vec::with_capacity(1_033);
  sample.extend_from_slice(&hash_li[..1_024]);
  sample.extend(gen_hashes(9, 0xA5A5_5A5A_1234_5678));
  let expected: Vec<usize> = sample.iter().map(|&h| mph.index_hash(h)).collect();

  for &len in &[0usize, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17, 31, 32, 33, 65] {
    let queries = &sample[..len];
    let want = &expected[..len];

    let mut out = vec![usize::MAX; len];
    mph.index_batch(queries, &mut out);
    assert_eq!(out.as_slice(), want, "owned batch mismatch for len {len}");

    out.fill(usize::MAX);
    view.index_batch(queries, &mut out);
    assert_eq!(out.as_slice(), want, "view batch mismatch for len {len}");

    check_all_windows!(check_batch, &view, queries, want);
    check_all_windows!(check_stream, &view, queries, want);
  }

  // The default stream helper must agree with the explicit default window.
  let queries = &sample[..1_033];
  let want = &expected[..1_033];
  let default_stream: Vec<usize> = mph.index_stream(queries.iter().copied()).collect();
  assert_eq!(default_stream.as_slice(), want);
  let view_stream: Vec<usize> = view.index_stream(queries.iter().copied()).collect();
  assert_eq!(view_stream.as_slice(), want);
}

#[test]
fn batch_and_stream_match_on_empty_and_single_key_tables() {
  for &n in &[0usize, 1] {
    let (_hash_li, mph, raw) = build_view(n, 0x0123_4567_89AB_CDEF);
    let view = PtrMphRef::from_bytes(&raw).expect("decode view");
    let queries = gen_hashes(37, 0xDEAD_BEEF_CAFE_BABE);
    let want = vec![0usize; queries.len()];

    let mut out = vec![usize::MAX; queries.len()];
    mph.index_batch(&queries, &mut out);
    assert_eq!(out, want, "owned batch mismatch for len {n}");

    out.fill(usize::MAX);
    view.index_batch_window::<32>(&queries, &mut out);
    assert_eq!(out, want, "view batch mismatch for len {n}");

    check_all_windows!(check_batch, &view, &queries[..], &want[..]);
    check_all_windows!(check_stream, &view, &queries[..], &want[..]);

    let default_stream: Vec<usize> = view.index_stream(queries.iter().copied()).collect();
    assert_eq!(default_stream, want, "default stream mismatch for len {n}");
  }
}

#[test]
fn batch_prefix_semantics_and_untouched_output_tail() {
  let (hash_li, mph, raw) = build_view(1_024, 0x9E37_79B9_7F4A_7C15);
  let view = PtrMphRef::from_bytes(&raw).expect("decode view");
  let expected: Vec<usize> = hash_li.iter().map(|&h| mph.index_hash(h)).collect();

  // Shorter output slice resolves only its own prefix.
  let mut short = vec![usize::MAX; 5];
  view.index_batch(&hash_li, &mut short);
  assert_eq!(short.as_slice(), &expected[..5]);

  // Longer output slice leaves entries beyond the input length untouched.
  let mut long = vec![usize::MAX; hash_li.len() + 7];
  view.index_batch_window::<32>(&hash_li, &mut long);
  assert_eq!(&long[..hash_li.len()], expected.as_slice());
  assert!(long[hash_li.len()..].iter().all(|&v| v == usize::MAX));

  // Empty input leaves the output slice untouched.
  let mut untouched = vec![usize::MAX; 9];
  view.index_batch_window::<16>(&[], &mut untouched);
  assert!(untouched.iter().all(|&v| v == usize::MAX));
}

#[test]
fn stream_size_hint_is_exact_and_lookups_do_not_allocate() {
  let (hash_li, mph, raw) = build_view(16_384, 0x517C_C1B7_2722_0A95);
  let view = PtrMphRef::from_bytes(&raw).expect("decode view");
  let queries: Vec<u64> = hash_li[..4_096].to_vec();
  let want: Vec<usize> = queries.iter().map(|&h| mph.index_hash(h)).collect();
  let want_sum = want
    .iter()
    .fold(0usize, |acc, &v| acc.wrapping_add(black_box(v)));

  let stream = view.index_stream(queries.iter().copied());
  assert_eq!(stream.size_hint(), (queries.len(), Some(queries.len())));
  let tiny = view.index_stream_window::<64, _>(queries[..4].iter().copied());
  assert_eq!(tiny.size_hint(), (4, Some(4)));

  // Warm up any lazy runtime dispatch state before counting allocations.
  let mut warm = [0usize; 256];
  view.index_batch(&queries[..256], &mut warm);
  let warm_stream = view
    .index_stream(queries[..256].iter().copied())
    .fold(0usize, |acc, v| acc.wrapping_add(v));
  assert_eq!(warm_stream, want[..256].iter().sum::<usize>());

  let (batch_sum, batch_allocs) = count_allocations(|| {
    let mut acc = 0usize;
    let mut out = [0usize; 256];
    for chunk in queries.chunks(256) {
      view.index_batch(chunk, &mut out[..chunk.len()]);
      for &v in &out[..chunk.len()] {
        acc = acc.wrapping_add(black_box(v));
      }
    }
    acc
  });
  assert_eq!(batch_allocs, 0, "batch lookup must not allocate");
  assert_eq!(batch_sum, want_sum);

  let (stream_sum, stream_allocs) = count_allocations(|| {
    view
      .index_stream(queries.iter().copied())
      .fold(0usize, |acc, v| acc.wrapping_add(black_box(v)))
  });
  assert_eq!(stream_allocs, 0, "stream lookup must not allocate");
  assert_eq!(stream_sum, want_sum);

  let (window_sum, window_allocs) = count_allocations(|| {
    let mut acc = 0usize;
    let mut out = [0usize; 256];
    for chunk in queries.chunks(256) {
      view.index_batch_window::<32>(chunk, &mut out[..chunk.len()]);
      for &v in &out[..chunk.len()] {
        acc = acc.wrapping_add(black_box(v));
      }
    }
    acc
  });
  assert_eq!(window_allocs, 0, "windowed batch lookup must not allocate");
  assert_eq!(window_sum, want_sum);
}
