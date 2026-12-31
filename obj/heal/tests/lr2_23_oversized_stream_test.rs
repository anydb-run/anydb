//! LR2_23 tests: `PoolRebalancer::with_allow_oversized_single_stream` lets a single object larger
//! than `max_byte_per_pass` stream in bounded chunks and yield before the next object, while the
//! default (`false`) continues to fail with `HealErr::BudgetExceeded`.

mod common;

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  HealBudget, HealBudgetCfg, HealErr, PoolRebalancer, RebalanceCfg, RebalanceCheckpoint,
  RebalanceTarget, StoreLocatorSwitch,
};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;

fn pattern(len: usize, seed: u8) -> Vec<u8> {
  (0..len)
    .map(|i| ((i.wrapping_mul(37) + usize::from(seed)) % 251) as u8)
    .collect()
}

#[hio::test]
async fn lr2_23_default_rejects_oversized_while_opt_in_streams_single_and_yields() {
  let k0 = ObjKey::parse("lr2_23/k0").unwrap();
  let k1 = ObjKey::parse("lr2_23/k1").unwrap();
  let v0 = pattern(20_000, 3);
  let v1 = pattern(2_048, 11);
  let cfg = RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 8_192,
  };

  // Default behavior rejects an oversized first object on both resumable and budgeted paths.
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  src.put(&k0, &v0, PutCond::if_absent()).await.unwrap();
  src.put(&k1, &v1, PutCond::if_absent()).await.unwrap();
  let default_reb = PoolRebalancer::new(cfg);
  let mut ckpt = RebalanceCheckpoint::default();
  let err = default_reb
    .rebalance_stream_resumable(&src, &dst, &switch, "lr2_23/", &mut ckpt)
    .await
    .unwrap_err();
  assert!(matches!(
    err,
    HealErr::BudgetExceeded {
      limit: 8_192,
      actual: 20_000,
    }
  ));
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 8_192,
    ..HealBudgetCfg::default()
  });
  let err_budgeted = default_reb
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "lr2_23/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap_err();
  assert!(matches!(
    err_budgeted,
    HealErr::BudgetExceeded {
      limit: 8_192,
      actual: 20_000,
    }
  ));
  assert!(matches!(dst.head(&k0).await, Err(ObjErr::NotFound)));
  assert_eq!(src.get(&k0).await.unwrap().data, v0);

  // Opt-in streams the oversized object in <= 8_192-byte chunks and yields before `k1`.
  let opt_in = PoolRebalancer::new(cfg).with_allow_oversized_single_stream(true);
  let mut ckpt = RebalanceCheckpoint::default();
  let s1 = opt_in
    .rebalance_stream_resumable(&src, &dst, &switch, "lr2_23/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s1.migrated, 1);
  assert_eq!(s1.bytes_moved, 20_000);
  assert!(!ckpt.completed);
  assert_eq!(
    ckpt.next_cursor.as_ref().map(|c| c.as_str()),
    Some("lr2_23/k0")
  );
  assert!(src.hooks.range_read_cnt.get() >= 3);
  assert!(matches!(src.head(&k0).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&k0).await.unwrap().data, v0);
  assert!(matches!(dst.head(&k1).await, Err(ObjErr::NotFound)));
  assert_eq!(src.get(&k1).await.unwrap().data, v1);

  let s2 = opt_in
    .rebalance_stream_resumable(&src, &dst, &switch, "lr2_23/", &mut ckpt)
    .await
    .unwrap();
  assert_eq!(s2.migrated, 1);
  assert_eq!(s2.bytes_moved, 2_048);
  assert!(ckpt.completed);
  assert!(matches!(src.head(&k1).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&k1).await.unwrap().data, v1);
}

#[hio::test]
async fn lr2_23_opt_in_budgeted_streams_oversized_below_min_chunk() {
  let k0 = ObjKey::parse("lr2_23/b0").unwrap();
  let k1 = ObjKey::parse("lr2_23/b1").unwrap();
  let v0 = pattern(12_000, 17);
  let v1 = pattern(1_000, 29);
  let cfg = RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 2_048,
  };

  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  src.put(&k0, &v0, PutCond::if_absent()).await.unwrap();
  src.put(&k1, &v1, PutCond::if_absent()).await.unwrap();

  let default_reb = PoolRebalancer::new(cfg);
  let mut ckpt = RebalanceCheckpoint::default();
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 2_048,
    ..HealBudgetCfg::default()
  });
  let err = default_reb
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "lr2_23/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap_err();
  assert!(matches!(err, HealErr::BudgetExceeded { .. }));

  let opt_in = PoolRebalancer::new(cfg).with_allow_oversized_single_stream(true);
  budget.reset_pass();
  let s1 = opt_in
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "lr2_23/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s1.migrated, 1);
  assert_eq!(s1.bytes_moved, 12_000);
  assert!(!ckpt.completed);
  assert_eq!(
    ckpt.next_cursor.as_ref().map(|c| c.as_str()),
    Some("lr2_23/b0")
  );
  assert!(src.hooks.range_read_cnt.get() >= 3);
  assert_eq!(dst.get(&k0).await.unwrap().data, v0);
  assert!(matches!(dst.head(&k1).await, Err(ObjErr::NotFound)));

  budget.reset_pass();
  let s2 = opt_in
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "lr2_23/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s2.migrated, 1);
  assert_eq!(s2.bytes_moved, 1_000);
  assert!(ckpt.completed);
  assert_eq!(dst.get(&k1).await.unwrap().data, v1);
}

#[hio::test]
async fn lr2_23_opt_in_yields_when_shared_budget_not_fresh() {
  let k0 = ObjKey::parse("lr2_23/busy0").unwrap();
  let v0 = pattern(12_000, 43);
  let opt_in = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 4_096,
  })
  .with_allow_oversized_single_stream(true);

  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  src.put(&k0, &v0, PutCond::if_absent()).await.unwrap();

  // Shared budget already spent earlier work; even when remaining shared bytes cover `v0`,
  // the pass must yield (`Ok`, `stopped_early`) instead of bypassing `max_byte_per_pass`.
  let mut ckpt = RebalanceCheckpoint::default();
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 64 * 1024,
    ..HealBudgetCfg::default()
  });
  budget.consume_rebuild(512);
  let s = opt_in
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "lr2_23/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s.migrated, 0);
  assert_eq!(s.bytes_moved, 0);
  assert!(!ckpt.completed);
  assert_eq!(ckpt.next_cursor, None);
  assert!(matches!(dst.head(&k0).await, Err(ObjErr::NotFound)));
  assert_eq!(src.get(&k0).await.unwrap().data, v0);
}
