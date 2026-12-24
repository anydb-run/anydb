use anydb_base::{
  MEM_SPILL_PCT, MEM_THROTTLE_PCT, MemLevel, MemPressure, MemTracker, SQLSTATE_OUT_OF_MEMORY,
  core_mem_tracker, core_mem_tracker_or_init, next_mem_query_id, set_core_mem_tracker,
};

#[test]
fn mem_tracker_hierarchy_pressure_and_atomic_rollback() {
  assert_eq!(MEM_THROTTLE_PCT, 70);
  assert_eq!(MEM_SPILL_PCT, 85);

  let node = MemTracker::new_node(1_000);
  let core = node.child_core(800);
  let query = core.child_query(1, 500);
  let op = query.child_operator(200);

  // Below 70% of op (140 B).
  let p = op.try_consume(100).unwrap();
  assert_eq!(p, MemPressure::Normal);
  assert_eq!(op.used(), 100);
  assert_eq!(query.used(), 100);
  assert_eq!(core.used(), 100);
  assert_eq!(node.used(), 100);

  // Reaches 70% (140 / 200) -> Throttle.
  let p = op.try_consume(40).unwrap();
  assert_eq!(p, MemPressure::Throttle);
  assert!(p.should_throttle());
  assert!(!p.should_spill());

  // Reaches 85% (170 / 200) -> Spill.
  let p = op.try_consume(30).unwrap();
  assert_eq!(p, MemPressure::Spill);
  assert!(p.should_spill());
  assert!(!p.is_reject());

  // Exceeds op limit (200) -> Reject with 53200 and leaves accounting unchanged.
  let err = op.try_consume(40).unwrap_err();
  assert_eq!(err.level, MemLevel::Operator);
  assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
  assert_eq!(err.used, 170);
  assert_eq!(err.limit, 200);
  assert_eq!(err.requested, 40);
  assert_eq!(op.used(), 170);
  assert_eq!(query.used(), 170);
  assert_eq!(core.used(), 170);
  assert_eq!(node.used(), 170);

  // Releasing restores every ancestor.
  op.release(170);
  assert_eq!(op.used(), 0);
  assert_eq!(query.used(), 0);
  assert_eq!(core.used(), 0);
  assert_eq!(node.used(), 0);
  assert_eq!(op.peak(), 170);
}

#[test]
fn mem_reservation_raii_auto_releases_on_drop_and_resize() {
  let node = MemTracker::new_node(1_000);
  let core = node.child_core(1_000);
  let query = core.child_query(42, 400);

  {
    let mut guard = query.try_reserve(100).unwrap();
    assert_eq!(guard.bytes(), 100);
    assert_eq!(query.used(), 100);

    let p = guard.grow(200).unwrap();
    assert_eq!(p, MemPressure::Throttle); // 300 / 400 = 75%
    assert_eq!(guard.bytes(), 300);
    assert_eq!(query.used(), 300);

    // Failed grow keeps prior balance intact.
    let err = guard.grow(150).unwrap_err();
    assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
    assert_eq!(guard.bytes(), 300);
    assert_eq!(query.used(), 300);

    guard.shrink(50);
    assert_eq!(guard.bytes(), 250);
    assert_eq!(query.used(), 250);

    let p = guard.resize(360).unwrap();
    assert_eq!(p, MemPressure::Spill); // 360 / 400 = 90%
    assert_eq!(query.used(), 360);
    // Guard drops here without explicit release().
  }

  assert_eq!(query.used(), 0);
  assert_eq!(core.used(), 0);
  assert_eq!(node.used(), 0);
  assert_eq!(query.peak(), 360);
}

#[test]
fn core_limit_rejection_marks_largest_live_query_canceled() {
  let node = MemTracker::new_node(10_000);
  let core = node.child_core(500);
  let q_small = core.child_query(101, 500);
  let q_big = core.child_query(202, 500);
  let q_dropped = core.child_query(303, 500);
  q_dropped.try_consume(100).unwrap();
  q_dropped.release(100);
  drop(q_dropped);

  q_small.try_consume(100).unwrap();
  q_big.try_consume(300).unwrap();
  assert!(!q_small.is_canceled());
  assert!(!q_big.is_canceled());

  // Third query pushes core over 500 -> rejects atomically and flags q_big (202).
  let q_new = core.child_query(404, 500);
  let err = q_new.try_consume(150).unwrap_err();
  assert_eq!(err.level, MemLevel::Core);
  assert_eq!(err.sqlstate(), SQLSTATE_OUT_OF_MEMORY);
  assert_eq!(err.canceled_query_id, Some(202));
  assert!(q_big.is_canceled());
  assert!(!q_small.is_canceled());
  assert_eq!(q_new.used(), 0);
  assert_eq!(core.used(), 400);

  // Release remaining queries.
  q_small.release(100);
  q_big.release(300);
  assert_eq!(core.used(), 0);
}

#[test]
fn thread_local_core_tracker_and_query_ids() {
  let installed = MemTracker::new_node(2_048).child_core(1_024);
  set_core_mem_tracker(installed);
  let fetched = core_mem_tracker().unwrap();
  assert_eq!(fetched.limit(), 1_024);
  let fetched2 = core_mem_tracker_or_init(999_999);
  assert_eq!(fetched2.limit(), 1_024);
  let id1 = next_mem_query_id();
  let id2 = next_mem_query_id();
  assert!(id2 > id1);
}

#[test]
fn large_active_query_churn_and_intrusive_unlink_selects_heaviest_victim() {
  let node = MemTracker::new_node(1_000_000);
  let core = node.child_core(100_000);

  let mut live = Vec::with_capacity(10_000);
  for i in 1..=10_000_u64 {
    let q = core.child_query(i, 100_000);
    if i == 5_000 {
      q.try_consume(40_000).unwrap();
    } else if i == 9_999 {
      q.try_consume(50_000).unwrap();
    }
    live.push(q);
  }
  // Drop the heaviest query so intrusive unlink must remove 9_999 before victim scan.
  let dropped = live.remove(9_998);
  dropped.release(50_000);
  drop(dropped);

  // Churn 10_000 short queries.
  for i in 20_000..30_000_u64 {
    let q = core.child_query(i, 1_000);
    q.try_consume(100).unwrap();
    q.release(100);
  }

  let challenger = core.child_query(99_999, 100_000);
  let err = challenger.try_consume(70_000).unwrap_err();
  assert_eq!(err.level, MemLevel::Core);
  assert_eq!(err.canceled_query_id, Some(5_000));
  assert_eq!(core.used(), 40_000);
  assert_eq!(challenger.used(), 0);
  live[4_999].release(40_000);
}
