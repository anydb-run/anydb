//! O08/RV24 rebalance and online decommission tests: resumable cursor/stream migration,
//! digest conflict rejection, zero-progress abort, and zero-budget validation.

mod common;

use std::cell::Cell;

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  HealErr, HealResult, PoolRebalancer, PoolTopologyDrain, RebalanceCfg, RebalanceCheckpoint,
  StoreLocatorSwitch,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;

struct MockTopology {
  draining: Cell<bool>,
  decommissioned: Cell<bool>,
}

impl MockTopology {
  fn new() -> Self {
    Self {
      draining: Cell::new(false),
      decommissioned: Cell::new(false),
    }
  }
}

impl PoolTopologyDrain for MockTopology {
  async fn enter_draining(&self) -> HealResult<()> {
    self.draining.set(true);
    Ok(())
  }

  async fn complete_decommission(&self) -> HealResult<()> {
    assert!(self.draining.get());
    self.decommissioned.set(true);
    Ok(())
  }
}

#[hio::test]
async fn o08_rebalance_budget_resumable_and_pool_decommission_closure() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());

  let k_big = ObjKey::parse("mig/big").unwrap();
  src
    .put(&k_big, &vec![0xaa; 2048], PutCond::if_absent())
    .await
    .unwrap();
  let tiny_reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 512,
  });
  let err = tiny_reb
    .rebalance_prefix_checked(&src, &dst, &switch, "mig/")
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 512,
      actual: 2048
    }
  ));
  assert_eq!(src.get(&k_big).await.unwrap().data.len(), 2048);

  let mut expected = Vec::new();
  for i in 0..5_u32 {
    let k = ObjKey::parse(&format!("pool0/obj_{i:02}")).unwrap();
    let val: Vec<u8> = (0..12_000)
      .map(|j| ((i as usize + j) % 251) as u8)
      .collect();
    src.put(&k, &val, PutCond::if_absent()).await.unwrap();
    expected.push((k, val));
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 2,
    max_byte_per_pass: 16 * 1024,
  });
  let topo = MockTopology::new();
  let report = reb
    .decommission_pool(&src, &dst, &switch, &topo, "pool0/")
    .await
    .unwrap();
  assert!(topo.draining.get());
  assert!(topo.decommissioned.get());
  assert_eq!(report.remaining_objects, 0);
  assert_eq!(report.stats.migrated, 5);
  assert!(report.batches >= 3);

  for (k, val) in expected {
    assert!(matches!(src.head(&k).await, Err(ObjErr::NotFound)));
    assert_eq!(dst.get(&k).await.unwrap().data, val);
  }

  let mut ckpt = RebalanceCheckpoint::default();
  let s_empty = reb
    .rebalance_prefix_resumable(&src, &dst, &switch, "pool0/", &mut ckpt)
    .await
    .unwrap();
  assert!(ckpt.completed);
  assert_eq!(s_empty.migrated, 0);
}

#[hio::test]
async fn o08_decommission_aborts_on_destination_digest_conflict_without_hang() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let topo = MockTopology::new();

  let k_conflict = ObjKey::parse("pool_c/conflict").unwrap();
  let k_ok = ObjKey::parse("pool_c/ok").unwrap();
  src
    .put(&k_conflict, b"source-payload", PutCond::if_absent())
    .await
    .unwrap();
  dst
    .put(&k_conflict, b"dst-different!", PutCond::if_absent())
    .await
    .unwrap();
  src
    .put(&k_ok, b"migrates-cleanly", PutCond::if_absent())
    .await
    .unwrap();

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 64 * 1024,
  });
  let err = reb
    .decommission_pool(&src, &dst, &switch, &topo, "pool_c/")
    .await
    .unwrap_err();
  assert!(
    matches!(err, HealErr::Switch(ref msg) if msg.contains("conflict")),
    "expected explicit digest conflict error, got {err:?}"
  );
  assert!(!topo.decommissioned.get());
  assert_eq!(src.get(&k_conflict).await.unwrap().data, b"source-payload");
  assert_eq!(dst.get(&k_conflict).await.unwrap().data, b"dst-different!");
  assert!(matches!(src.head(&k_ok).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&k_ok).await.unwrap().data, b"migrates-cleanly");
}

#[hio::test]
async fn o08_decommission_aborts_when_full_sweep_makes_zero_progress() {
  let src = SpyMemStore::new();
  src.hooks.delete_always_conflict.set(true);
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let topo = MockTopology::new();

  for i in 0..2_u32 {
    let k = ObjKey::parse(&format!("stall/k{i}")).unwrap();
    src
      .put(&k, format!("payload-{i}").as_bytes(), PutCond::if_absent())
      .await
      .unwrap();
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 1,
    max_byte_per_pass: 64 * 1024,
  });
  let err = reb
    .decommission_pool(&src, &dst, &switch, &topo, "stall/")
    .await
    .unwrap_err();
  assert!(
    matches!(err, HealErr::Switch(ref msg) if msg.contains("no migration progress")),
    "expected zero-progress abort error, got {err:?}"
  );
  assert!(!topo.decommissioned.get());
}

#[hio::test]
async fn rv24_02_stream_rebalance_avoids_torn_commit_double_read_and_zero_budget_hang() {
  let key = ObjKey::parse("rv24/race/obj").unwrap();
  let v1 = vec![0x11_u8; 16 * 1024];
  let v2 = vec![0x22_u8; 16 * 1024];

  let src = SpyMemStore::new();
  *src.hooks.mutate_on_first_range.borrow_mut() = Some((key.clone(), v2.clone()));
  src.put(&key, &v1, PutCond::if_absent()).await.unwrap();

  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 64 * 1024,
  });
  let mut ckpt = RebalanceCheckpoint {
    stream_chunk_byte: 4096,
    ..RebalanceCheckpoint::default()
  };

  let s1 = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "rv24/race/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s1.version_conflicts, 1);
  assert_eq!(s1.skipped, 1);
  assert_eq!(s1.migrated, 0);
  assert!(matches!(dst.head(&key).await, Err(ObjErr::NotFound)));

  ckpt.next_cursor = None;
  ckpt.completed = false;
  let s2 = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "rv24/race/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s2.migrated, 1);
  assert_eq!(dst.hooks.get_stream_cnt.get(), 0);
  assert!(matches!(src.head(&key).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&key).await.unwrap().data, v2);

  let zero_reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 0,
    max_byte_per_pass: 64 * 1024,
  });
  let k_left = ObjKey::parse("rv24/zero/left").unwrap();
  src
    .put(&k_left, b"data", PutCond::if_absent())
    .await
    .unwrap();
  let topo = MockTopology::new();
  assert!(matches!(
    zero_reb
      .rebalance_prefix_resumable(&src, &dst, &switch, "rv24/zero/", &mut ckpt)
      .await,
    Err(HealErr::BudgetExceeded { limit: 0, .. })
  ));
  assert!(matches!(
    zero_reb
      .rebalance_stream_resumable(&src, &dst, &switch, "rv24/zero/", &mut ckpt)
      .await,
    Err(HealErr::BudgetExceeded { limit: 0, .. })
  ));
  assert!(matches!(
    zero_reb
      .decommission_pool(&src, &dst, &switch, &topo, "rv24/zero/")
      .await,
    Err(HealErr::BudgetExceeded { limit: 0, .. })
  ));
}
