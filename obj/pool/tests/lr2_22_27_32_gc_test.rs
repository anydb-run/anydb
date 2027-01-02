//! Regression tests for LR2_27 (generational GC grace pruning & lease-loss reset),
//! LR2_22 (decommission pending-GC gate & orphan intent convergence), and
//! LR2_32 (`hio_exec::now_instant()` clock domain unification).

use core::{
  error::Error as StdError,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{thread, time::Instant};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentId, ExtentKeyCodec, GcPassBudget, HealthCfg, PoolCfg,
  PoolCluster,
};
use anydb_spi_obj::{CodecKind, DeleteCond, ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{PoolId, SetId};
use anyframe::FrameSpec;
use ec_stripe::EcProfile;
use hio_exec::CoreContext;
use icode::Encode;
use ihash::hash128;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;
type TestCluster = PoolCluster<MemObjStore, MemObjStore>;

const GC_PREFIX: &str = "sys/pool/gc/";
const HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const GC_MAGIC: [u8; 4] = *b"PGCI";
const GC_VERSION: u16 = 3;
const HANDOFF_MAGIC: [u8; 4] = *b"PGCH";
const HANDOFF_VERSION: u16 = 2;

#[derive(Clone, Copy, Encode)]
enum TestGcOrigin {
  Unpublished,
  Obsolete,
}

#[derive(Encode)]
struct TestGcIntent {
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
  origin: TestGcOrigin,
  next_chunk_idx: u32,
}

#[derive(Clone, Copy, Encode)]
#[repr(u8)]
enum TestHandoffKind {
  Obsolete = 1,
  Unpublished = 2,
  UnpublishedInflight = 3,
}

#[derive(Encode)]
struct TestGcHandoff {
  kind: TestHandoffKind,
  pool_id: u32,
  set_id: u32,
  version: u64,
  chunk_cnt: u32,
  key: String,
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw)?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn poll_sync<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    thread::yield_now();
  }
}

fn encode_frame(magic: [u8; 4], version: u16, payload: &[u8]) -> Vec<u8> {
  anyframe::encode_frame(FrameSpec::raw(magic, version), payload).unwrap_or_default()
}

fn gc_intent_key(
  defer_grace: bool,
  pool_id: u32,
  version: u64,
  logical: &str,
) -> TestResult<ObjKey> {
  let obj_key = k(logical)?;
  let ext = ExtentId::new(PoolId(pool_id), SetId(0), version, &obj_key);
  Ok(ExtentKeyCodec::encode_gc_intent_key(defer_grace, ext)?)
}

fn handoff_key(version: u64, logical: &str) -> TestResult<ObjKey> {
  let key_hash = hash128(logical.as_bytes());
  k(&format!("{HANDOFF_PREFIX}{key_hash:032x}/{version:016x}"))
}

fn put_intent(
  meta: &MemObjStore,
  pool_id: u32,
  version: u64,
  logical: &str,
  origin: TestGcOrigin,
) -> TestResult<ObjKey> {
  let defer_grace = matches!(origin, TestGcOrigin::Obsolete);
  let gkey = gc_intent_key(defer_grace, pool_id, version, logical)?;
  let intent = TestGcIntent {
    pool_id,
    set_id: 0,
    version,
    chunk_cnt: 1,
    key: logical.to_owned(),
    origin,
    next_chunk_idx: 0,
  };
  let encoded = encode_frame(GC_MAGIC, GC_VERSION, &icode::encode(&intent));
  poll_sync(meta.put(&gkey, &encoded, raw_over()))?;
  Ok(gkey)
}

fn put_handoff(
  meta: &MemObjStore,
  pool_id: u32,
  version: u64,
  logical: &str,
  kind: TestHandoffKind,
) -> TestResult<ObjKey> {
  let hkey = handoff_key(version, logical)?;
  let handoff = TestGcHandoff {
    kind,
    pool_id,
    set_id: 0,
    version,
    chunk_cnt: 1,
    key: logical.to_owned(),
  };
  let encoded = encode_frame(HANDOFF_MAGIC, HANDOFF_VERSION, &icode::encode(&handoff));
  poll_sync(meta.put(&hkey, &encoded, raw_over()))?;
  Ok(hkey)
}

fn make_pool(
  pool_id: u32,
  prefix: &str,
  drives: &[MemObjStore],
) -> TestResult<PoolCfg<MemObjStore>> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(i, d)| DriveSpec::new(format!("{prefix}-d{i}"), d.clone()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(2, 1, 4096)?,
    1,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

fn drives3() -> Vec<MemObjStore> {
  (0..3).map(|_| MemObjStore::new()).collect()
}

fn list_gc_keys(meta: &MemObjStore) -> TestResult<Vec<String>> {
  let page = poll_sync(meta.list_page(&ListPageReq::prefix(GC_PREFIX, 256)))?;
  Ok(
    page
      .item_li
      .into_iter()
      .map(|m| m.key.as_str().to_owned())
      .collect(),
  )
}

fn budget_intents(max_intents: usize) -> GcPassBudget {
  GcPassBudget {
    max_intents,
    max_deleted_shards: None,
    max_duration: None,
  }
}

#[test]
fn lr2_27_multipage_generational_prune_wraparound_and_lease_reset() -> TestResult {
  let meta = MemObjStore::new();
  let drives = drives3();
  let cfg = ClusterCfg {
    gc_grace: Duration::from_secs(60),
    ..ClusterCfg::default()
  };
  let pool = make_pool(1, "lr2-27", &drives)?;
  let cluster: TestCluster = poll_sync(PoolCluster::open(meta.clone(), cfg, vec![pool]))?;

  let mut intent_keys = Vec::with_capacity(200);
  for i in 0..200_usize {
    let key = put_intent(
      &meta,
      1,
      i as u64 + 1,
      &format!("obj/{i:04}"),
      TestGcOrigin::Obsolete,
    )?;
    intent_keys.push(key);
  }

  let t0 = Instant::now();
  // Walk all 200 intents across 4 bounded pages of 50 without premature cross-page pruning.
  for page_idx in 0..4_usize {
    let out = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(50)))?;
    assert_eq!(out.stats.scanned, 50);
    assert_eq!(out.stats.deferred_grace, 50);
    assert_eq!(cluster.gc_seen_len(), (page_idx + 1) * 50);
  }
  assert!(!cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 200);

  // Drop the tail 150 intents; a fresh full scan retains only the surviving 50 entries.
  for key in &intent_keys[50..] {
    let _ = poll_sync(meta.delete(key, DeleteCond::any()))?;
  }
  let pruned = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(64)))?;
  assert_eq!(pruned.stats.scanned, 50);
  assert_eq!(pruned.stats.deferred_grace, 50);
  assert!(!cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 50);

  // Re-populate to 200, position cursor at 100, then remove 50..200 to force wrap-around.
  for (i, slot) in intent_keys.iter_mut().enumerate().skip(50) {
    let key = put_intent(
      &meta,
      1,
      i as u64 + 1,
      &format!("obj/{i:04}"),
      TestGcOrigin::Obsolete,
    )?;
    *slot = key;
  }
  let p1 = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(50)))?;
  let p2 = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(50)))?;
  assert_eq!(p1.stats.deferred_grace, 50);
  assert_eq!(p2.stats.deferred_grace, 50);
  assert!(cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 100);

  for key in &intent_keys[50..] {
    let _ = poll_sync(meta.delete(key, DeleteCond::any()))?;
  }
  // Empty suffix triggers wrap-around to head with a fresh scan generation.
  let wrapped = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(64)))?;
  assert_eq!(wrapped.stats.scanned, 50);
  assert_eq!(wrapped.stats.deferred_grace, 50);
  assert!(!cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 50);

  // Partial scan followed by lease-loss reset clears both cursor and seen table.
  let _ = poll_sync(cluster.run_gc_pass_bounded_at(t0, budget_intents(10)))?;
  assert!(cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 50);
  cluster.reset_gc_lease_state();
  assert!(!cluster.has_gc_cursor());
  assert_eq!(cluster.gc_seen_len(), 0);
  Ok(())
}

#[test]
fn lr2_22_decommission_gate_and_orphan_intent_convergence() -> TestResult {
  let meta = MemObjStore::new();
  let d1 = drives3();
  let d2 = drives3();
  let cfg = ClusterCfg {
    gc_grace: Duration::from_secs(60),
    ..ClusterCfg::default()
  };
  let p1 = make_pool(1, "lr2-22-p1", &d1)?;
  let p2 = make_pool(2, "lr2-22-p2", &d2)?;
  let cluster: TestCluster = poll_sync(PoolCluster::open(meta.clone(), cfg, vec![p1, p2.clone()]))?;

  // Online pending Obsolete intent blocks decommission gate for pool 1 only.
  let p1_intent = put_intent(&meta, 1, 10, "p1/obsolete", TestGcOrigin::Obsolete)?;
  assert!(!poll_sync(cluster.has_live_objects_in_pool(PoolId(1)))?);
  assert!(poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(2)))?);

  // Offline drive group does not block decommission gate.
  assert!(cluster.set_drive_online("lr2-22-p1-d0", false));
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);
  assert!(cluster.set_drive_online("lr2-22-p1-d0", true));
  assert!(poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);

  // Reclaim pool 1 intent after grace elapses; gate clears.
  let t0 = Instant::now();
  let defer = poll_sync(cluster.run_gc_pass_at(t0, 16))?;
  assert_eq!(defer.deferred_grace, 1);
  let reclaimed = poll_sync(cluster.run_gc_pass_at(t0 + Duration::from_secs(61), 16))?;
  assert_eq!(reclaimed.reclaimed_intents, 1);
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);
  assert!(poll_sync(meta.get(&p1_intent)).is_err());

  // Handoff targeting online pool 1 also holds the gate until removed or offline.
  let hkey = put_handoff(&meta, 1, 11, "p1/handoff", TestHandoffKind::Obsolete)?;
  let _ = (
    TestHandoffKind::Unpublished,
    TestHandoffKind::UnpublishedInflight,
  );
  assert!(poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(2)))?);
  assert!(cluster.set_drive_online("lr2-22-p1-d1", false));
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);
  assert!(cluster.set_drive_online("lr2-22-p1-d1", true));
  let _ = poll_sync(meta.delete(&hkey, DeleteCond::any()))?;
  assert!(!poll_sync(cluster.has_pending_gc_or_handoff(PoolId(1)))?);

  // Drain and decommission pool 1, then reopen mounting only pool 2.
  let _ = poll_sync(cluster.drain_pool_persisted(PoolId(1)))?;
  let _ = poll_sync(cluster.decommission_pool_persisted(PoolId(1)))?;
  let reopened: TestCluster = poll_sync(PoolCluster::open_existing(
    meta.clone(),
    ClusterCfg {
      gc_grace: Duration::ZERO,
      ..ClusterCfg::default()
    },
    vec![p2],
  ))?;

  // Place orphaned pool 1 intent at head before active pool 2 intent.
  let _orphan_p1 = put_intent(&meta, 1, 1, "a/orphan-p1", TestGcOrigin::Unpublished)?;
  let _active_p2 = put_intent(&meta, 2, 2, "z/active-p2", TestGcOrigin::Obsolete)?;

  let pass1 = poll_sync(reopened.run_gc_pass_bounded(budget_intents(1)))?;
  assert_eq!(pass1.stats.reclaimed_intents, 1);
  assert_eq!(pass1.stats.retry_later, 0);

  let pass2 = poll_sync(reopened.run_gc_pass_bounded(budget_intents(1)))?;
  assert_eq!(pass2.stats.reclaimed_intents, 1);
  assert_eq!(pass2.stats.retry_later, 0);
  assert!(!pass2.has_more);
  assert!(list_gc_keys(&meta)?.is_empty());

  // Unknown non-decommissioned pool intent stays retained with `retry_later == 1`.
  let unknown = put_intent(&meta, 99, 3, "m/unknown", TestGcOrigin::Unpublished)?;
  let pass3 = poll_sync(reopened.run_gc_pass_bounded(budget_intents(4)))?;
  assert_eq!(pass3.stats.reclaimed_intents, 0);
  assert_eq!(pass3.stats.retry_later, 1);
  assert_eq!(list_gc_keys(&meta)?, vec![unknown.as_str().to_owned()]);
  Ok(())
}

#[test]
fn lr2_32_gc_and_heal_signal_follow_hio_virtual_clock() -> TestResult {
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();
  ctx.set_clock_anchor(Instant::now(), 0);

  let meta = MemObjStore::new();
  let drives = drives3();
  let cfg = ClusterCfg {
    gc_grace: Duration::from_secs(30),
    health: HealthCfg {
      cooldown: Duration::from_secs(30),
      ..HealthCfg::default()
    },
    ..ClusterCfg::default()
  };
  let pool = make_pool(1, "lr2-32", &drives)?;
  let cluster: TestCluster = poll_sync(PoolCluster::open(meta.clone(), cfg, vec![pool]))?;

  let obj_key = k("lr2_32/obj")?;
  let payload_v1 = vec![0x11_u8; 4096];
  let payload_v2 = vec![0x22_u8; 4096];
  poll_sync(cluster.put_ec(&obj_key, &payload_v1, raw_absent()))?;
  poll_sync(cluster.put_ec(&obj_key, &payload_v2, raw_over()))?;

  // GC grace advances strictly with the virtual clock, not real elapsed time.
  let s0 = poll_sync(cluster.run_gc_pass(16))?;
  assert_eq!(s0.deferred_grace, 1);
  assert_eq!(s0.reclaimed_intents, 0);

  ctx.advance_time(29_000_000_000);
  let s1 = poll_sync(cluster.run_gc_pass(16))?;
  assert_eq!(s1.deferred_grace, 1);
  assert_eq!(s1.reclaimed_intents, 0);

  // Heal plan circuit-open health follows the same virtual clock domain.
  cluster.mark_drive_circuit_open("lr2-32-d0");
  let open_plan =
    poll_sync(cluster.inspect_ec_heal_plan(&obj_key))?.ok_or("missing ec heal plan")?;
  assert!(!open_plan.all_healthy);

  ctx.advance_time(31_000_000_000);
  let s2 = poll_sync(cluster.run_gc_pass(16))?;
  assert_eq!(s2.reclaimed_intents, 1);

  // Still only 2s past `mark_drive_circuit_open`, so drive remains circuit-open.
  let still_open =
    poll_sync(cluster.inspect_ec_heal_plan(&obj_key))?.ok_or("missing ec heal plan")?;
  assert!(!still_open.all_healthy);

  ctx.advance_time(60_000_000_000);
  let cooled_plan =
    poll_sync(cluster.inspect_ec_heal_plan(&obj_key))?.ok_or("missing ec heal plan")?;
  assert!(cooled_plan.all_healthy);
  Ok(())
}
