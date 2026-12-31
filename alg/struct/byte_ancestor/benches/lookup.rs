use std::{
  alloc::{GlobalAlloc, Layout, System},
  collections::BTreeMap,
  hint::black_box,
  sync::atomic::{AtomicUsize, Ordering},
  time::Instant,
};

use byte_ancestor::PrefixIndex;

const PROBE: usize = 4096;
const ROUND: usize = 7;

struct CountingAlloc;

static LIVE_BYTES: AtomicUsize = AtomicUsize::new(0);
static PEAK_BYTES: AtomicUsize = AtomicUsize::new(0);
static ALLOC_OPS: AtomicUsize = AtomicUsize::new(0);

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

// SAFETY: forwards every allocation call verbatim to `System` while tracking byte counters.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: `GlobalAlloc::alloc` callers must uphold `System.alloc`'s non-zero layout precondition.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      ALLOC_OPS.fetch_add(1, Ordering::Relaxed);
      let live = LIVE_BYTES.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
      let mut peak = PEAK_BYTES.load(Ordering::Relaxed);
      while live > peak {
        match PEAK_BYTES.compare_exchange_weak(peak, live, Ordering::Relaxed, Ordering::Relaxed) {
          Ok(_) => break,
          Err(cur) => peak = cur,
        }
      }
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    LIVE_BYTES.fetch_sub(layout.size(), Ordering::Relaxed);
    // SAFETY: `GlobalAlloc::dealloc` callers guarantee `ptr` came from `System` with the same `layout`.
    unsafe { System.dealloc(ptr, layout) };
  }
}

fn reset_peak() -> (usize, usize) {
  let live = LIVE_BYTES.load(Ordering::Relaxed);
  PEAK_BYTES.store(live, Ordering::Relaxed);
  let ops = ALLOC_OPS.load(Ordering::Relaxed);
  (live, ops)
}

fn latency_stats(query: &[Vec<u8>], lookup: impl Fn(&[u8]) -> Option<usize>) -> (f64, f64, f64) {
  let mut sample = Vec::with_capacity(query.len());
  let mut round_med = [0.0; ROUND];
  for slot in &mut round_med {
    let start = Instant::now();
    for key in query {
      black_box(lookup(black_box(key)));
    }
    *slot = start.elapsed().as_secs_f64() * 1e9 / query.len() as f64;
  }
  round_med.sort_unstable_by(f64::total_cmp);
  for key in query {
    let t0 = Instant::now();
    black_box(lookup(black_box(key)));
    sample.push(t0.elapsed().as_secs_f64() * 1e9);
  }
  sample.sort_unstable_by(f64::total_cmp);
  let p50 = sample[sample.len() / 2];
  let p99 = sample[(sample.len() * 99) / 100];
  (round_med[ROUND / 2], p50, p99)
}

fn run_case(name: &str, map: &BTreeMap<Vec<u8>, usize>, query: &[Vec<u8>]) {
  let (live_before, _) = reset_peak();
  let start = Instant::now();
  let index: PrefixIndex<_> = map.iter().map(|(key, &id)| (key, id)).collect();
  let build = start.elapsed();
  let peak_build = PEAK_BYTES
    .load(Ordering::Relaxed)
    .saturating_sub(live_before);
  let retained = LIVE_BYTES
    .load(Ordering::Relaxed)
    .saturating_sub(live_before);
  let bytes_per_key = if map.is_empty() {
    0.0
  } else {
    retained as f64 / map.len() as f64
  };
  let peak_per_key = if map.is_empty() {
    0.0
  } else {
    peak_build as f64 / map.len() as f64
  };

  let scan = |key: &[u8]| {
    map
      .range(..=key.to_vec())
      .filter(|(k, _)| key.starts_with(k))
      .max_by_key(|(k, _)| k.len())
      .map(|(_, &v)| v)
  };
  let lookup = |key: &[u8]| index.matching(key).last().map(|(_, &id)| id);

  let (_, ops_before) = reset_peak();
  for key in query {
    assert_eq!(scan(key), lookup(key));
  }
  let (_, ops_after_oracle) = reset_peak();
  for key in query {
    black_box(lookup(black_box(key)));
  }
  let query_allocs = ALLOC_OPS.load(Ordering::Relaxed) - ops_after_oracle;
  assert_eq!(query_allocs, 0, "{name}: matching() must not allocate");
  let _ = ops_before;

  let (scan_med, _, scan_p99) = latency_stats(query, scan);
  let (idx_med, idx_p50, idx_p99) = latency_stats(query, lookup);
  println!(
    "case={name} n={} build={build:?} retained={retained}B ({bytes_per_key:.1}B/key) peak={peak_build}B ({peak_per_key:.1}B/key) q_alloc={query_allocs} scan={scan_med:.1}ns (p99={scan_p99:.1}ns) index={idx_med:.1}ns (p50={idx_p50:.1}ns p99={idx_p99:.1}ns)",
    map.len()
  );
}

fn main() {
  for count in [16, 256, 4096] {
    let map: BTreeMap<_, _> = (0..count)
      .map(|id: usize| (id.to_be_bytes().to_vec(), id))
      .collect();
    let query: Vec<_> = (0..PROBE)
      .map(|i| {
        ((i * 4051) % (count * 2))
          .to_be_bytes()
          .into_iter()
          .chain([0xff])
          .collect::<Vec<_>>()
      })
      .collect();
    run_case(&format!("u64_be_{count}"), &map, &query);
  }

  // Realistic hierarchical routing/subscription prefix distribution with long shared prefixes.
  let mut path_map = BTreeMap::new();
  path_map.insert(Vec::new(), 0_usize);
  let mut id = 1_usize;
  for org in 0..16_usize {
    let org_p = format!("/org-{org:03}/");
    path_map.insert(org_p.as_bytes().to_vec(), id);
    id += 1;
    for env in ["prod", "staging", "dev", "canary"] {
      let env_p = format!("{org_p}{env}/");
      path_map.insert(env_p.as_bytes().to_vec(), id);
      id += 1;
      for svc in 0..16_usize {
        let svc_p = format!("{env_p}db-{svc:02}/shard-");
        path_map.insert(svc_p.as_bytes().to_vec(), id);
        id += 1;
      }
    }
  }
  let path_query: Vec<_> = (0..PROBE)
    .map(|i| {
      let org = i % 20;
      let env = ["prod", "staging", "dev", "canary"][(i / 20) % 4];
      let svc = (i / 80) % 20;
      format!("/org-{org:03}/{env}/db-{svc:02}/shard-{}/table", i % 64).into_bytes()
    })
    .collect();
  run_case("path_hierarchy", &path_map, &path_query);

  // Full 256-byte root fan-out with nested suffixes.
  let mut dense_map = BTreeMap::new();
  for b in 0..=u8::MAX {
    dense_map.insert(vec![b], usize::from(b));
    dense_map.insert(vec![b, 0, 255, b], 1000 + usize::from(b));
  }
  let dense_query: Vec<_> = (0..PROBE)
    .map(|i| {
      let b = (i & 0xff) as u8;
      vec![b, 0, 255, b, (i >> 8) as u8]
    })
    .collect();
  run_case("dense_256_fanout", &dense_map, &dense_query);
}
