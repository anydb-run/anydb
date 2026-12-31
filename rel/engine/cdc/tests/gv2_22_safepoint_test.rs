//! Regression tests for GV2_22: checked deadline arithmetic on `i64::MAX` TTL
//! and single-allocation barrier installation without duplicate `String` cloning.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error,
  time::Instant,
};

use anydb_base::Tso;
use anydb_cdc::{Error, GcSafePoint, SafePointRegistration};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceId, KeyspaceSlot};
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  static COUNT_ENABLED: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

// SAFETY: Every allocation and deallocation is forwarded unchanged to `System`.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let _ = COUNT_ENABLED.try_with(|enabled| {
      if enabled.get() {
        let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      }
    });
    // SAFETY: Caller upholds `GlobalAlloc::alloc` layout invariants for `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` and `layout` came from a matching `System.alloc` call.
    unsafe { System.dealloc(ptr, layout) }
  }
}

fn count_allocs<T>(f: impl FnOnce() -> T) -> (T, usize) {
  COUNT_ENABLED.with(|enabled| enabled.set(false));
  ALLOC_CNT.with(|cnt| cnt.set(0));
  COUNT_ENABLED.with(|enabled| enabled.set(true));
  let res = f();
  COUNT_ENABLED.with(|enabled| enabled.set(false));
  let cnt = ALLOC_CNT.with(Cell::get);
  (res, cnt)
}

#[test]
fn ttl_i64_max_returns_invalid_safe_point_ttl_without_panic() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  let mut gc = GcSafePoint::new(keyspace.id().get());
  let reg = SafePointRegistration::new(&keyspace, KeyspaceSlot::Engine(EngineId::PG), 0, 1);
  let now = Instant::now();
  let sp = HlcTs::new(1_000, 0);

  let err = gc.set_barrier(reg.service_id(), sp, i64::MAX, now);
  assert!(matches!(err, Err(Error::InvalidSafePointTtl)));
  assert_eq!(gc.active_barrier_cnt(now), 0);

  let t100 = Tso::compose(100, 0)?;
  let arm_err = reg.arm(&mut gc, t100, i64::MAX);
  assert!(matches!(arm_err, Err(Error::InvalidSafePointTtl)));
  assert_eq!(gc.active_barrier_cnt(now), 0);
  Ok(())
}

#[test]
fn single_barrier_insert_avoids_duplicate_clone_and_renew_zero_allocs() -> TestResult {
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(1)?, "anydb");
  let mut gc = GcSafePoint::with_max_barriers(keyspace.id().get(), 8);
  let now = Instant::now();

  let warmup_id = "anydb_ks1_pg_node_1_slot_0";
  let target_id = "anydb_ks1_pg_node_1_slot_1";

  // Pre-warm hash table capacity so subsequent insert measures only string allocation.
  gc.set_barrier(warmup_id, HlcTs::new(50, 0), 60, now)?;
  gc.delete_barrier(warmup_id, now)?;

  let (insert_res, insert_allocs) =
    count_allocs(|| gc.set_barrier(target_id, HlcTs::new(100, 0), 60, now));
  assert_eq!(insert_res?, HlcTs::new(100, 0));
  assert_eq!(
    insert_allocs, 1,
    "single barrier insert must allocate at most once (shared Rc<str>), got {insert_allocs}"
  );

  let (renew_res, renew_allocs) =
    count_allocs(|| gc.set_barrier(target_id, HlcTs::new(200, 0), 60, now));
  assert_eq!(renew_res?, HlcTs::new(200, 0));
  assert_eq!(
    renew_allocs, 0,
    "renewing an existing barrier must perform zero heap allocations, got {renew_allocs}"
  );

  assert_eq!(gc.active_barrier_cnt(now), 1);
  assert_eq!(gc.barrier_floor(now), Some(HlcTs::new(200, 0)));
  Ok(())
}
