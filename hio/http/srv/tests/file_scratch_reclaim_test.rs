//! Integration tests for `FILE_SCRATCH_POOL` oversized shrink and +60s tickless drain.

use hio_exec::{CoreContext, RECLAIM_INTERVAL_NS};
use hio_srv::__test_file_scratch;

#[test]
fn file_scratch_pool_shrinks_oversized_and_drains_after_60s() {
  __test_file_scratch::reset();
  let ctx = CoreContext::with_now_ns(RECLAIM_INTERVAL_NS);
  let _guard = ctx.enter();

  __test_file_scratch::return_oversized_to_pool(__test_file_scratch::CHUNK_SIZE * 4);
  assert!(__test_file_scratch::has_reclaim());

  let (len, _, first_cap) = __test_file_scratch::pool_snapshot();
  assert_eq!(len, 1);
  assert!(first_cap <= __test_file_scratch::CHUNK_SIZE * 2);

  ctx.advance_time(2 * RECLAIM_INTERVAL_NS);
  assert!(__test_file_scratch::has_reclaim());

  ctx.advance_time(RECLAIM_INTERVAL_NS + __test_file_scratch::IDLE_DROP_NS);
  let (len, cap, _) = __test_file_scratch::pool_snapshot();
  assert_eq!(len, 0);
  assert_eq!(cap, 0);
  assert!(!__test_file_scratch::has_reclaim());
}
