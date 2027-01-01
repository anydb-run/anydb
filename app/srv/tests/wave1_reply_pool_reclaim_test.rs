//! Integration tests for `REPLY_POOLS` short-idle trimming and +60s tickless drain.

#![cfg(feature = "role-kv")]

use anydb_srv::server::node_kv::__test_reply_pool;
use hio_exec::{CoreContext, RECLAIM_INTERVAL_NS};

#[derive(Default)]
struct HotTag;

#[derive(Default)]
struct ColdTag;

#[test]
fn reply_pools_short_idle_trim_and_60s_drain_to_tickless() {
  __test_reply_pool::reset();
  let ctx = CoreContext::with_now_ns(RECLAIM_INTERVAL_NS);
  let _guard = ctx.enter();

  __test_reply_pool::touch_and_recycle::<HotTag>(__test_reply_pool::HOT_CAP, 24);
  __test_reply_pool::touch_and_recycle::<ColdTag>(__test_reply_pool::COLD_CAP, 8);
  assert!(__test_reply_pool::has_reclaim());

  ctx.advance_time(2 * RECLAIM_INTERVAL_NS);
  assert_eq!(
    __test_reply_pool::pool_len::<HotTag>(),
    Some(__test_reply_pool::HOT_IDLE_KEEP)
  );
  assert_eq!(
    __test_reply_pool::pool_len::<ColdTag>(),
    Some(__test_reply_pool::COLD_IDLE_KEEP)
  );
  assert!(__test_reply_pool::has_reclaim());

  ctx.advance_time(RECLAIM_INTERVAL_NS + __test_reply_pool::DRAIN_NS);
  assert!(__test_reply_pool::is_map_empty());
  assert_eq!(__test_reply_pool::map_capacity(), Some(0));
  assert!(!__test_reply_pool::has_reclaim());
}
