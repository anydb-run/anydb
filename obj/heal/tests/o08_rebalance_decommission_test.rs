//! O08/RV24 rebalance and online decommission tests: resumable cursor/stream migration,
//! digest conflict rejection, zero-progress abort, and zero-budget validation.

mod common;

use anydb_mock_obj::MemObjStore;
use anydb_obj_heal::{
  HealBudget, HealBudgetCfg, HealErr, LocatorSwitch, PoolRebalancer, RebalanceCfg,
  RebalanceCheckpoint, RebalanceTarget, StoreLocatorSwitch, SwitchCommit,
};
use anydb_spi_obj::{ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use common::SpyMemStore;

async fn drain_all_stream(
  reb: &PoolRebalancer,
  src: &SpyMemStore,
  dst: &SpyMemStore,
  switch: &StoreLocatorSwitch<MemObjStore>,
  prefix: &str,
) -> (usize, RebalanceCheckpoint) {
  let mut ckpt = RebalanceCheckpoint {
    stream_chunk_byte: 16 * 1024,
    ..RebalanceCheckpoint::default()
  };
  let mut batches = 0_usize;
  loop {
    let pass = reb
      .rebalance_stream_resumable(src, dst, switch, prefix, &mut ckpt)
      .await
      .unwrap();
    batches += 1;
    if ckpt.completed {
      let remaining = src
        .list_page(&ListPageReq::prefix(prefix, 1))
        .await
        .unwrap()
        .item_li
        .len();
      if remaining == 0 {
        return (batches, ckpt);
      }
      assert!(
        pass.migrated + pass.cleaned_up > 0 || ckpt.total.migrated + ckpt.total.cleaned_up > 0,
        "expected migration progress before re-sweep"
      );
      ckpt.next_cursor = None;
      ckpt.completed = false;
    }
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
  let (batches, ckpt) = drain_all_stream(&reb, &src, &dst, &switch, "pool0/").await;
  assert_eq!(ckpt.total.migrated, 5);
  assert!(batches >= 3);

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
async fn o08_rebalance_reports_destination_digest_conflict_without_hang() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());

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
  let mut ckpt = RebalanceCheckpoint::default();
  let stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "pool_c/", &mut ckpt)
    .await
    .unwrap();
  assert!(ckpt.completed);
  assert_eq!(stats.conflicts, 1);
  assert_eq!(stats.migrated, 1);
  assert_eq!(src.get(&k_conflict).await.unwrap().data, b"source-payload");
  assert_eq!(dst.get(&k_conflict).await.unwrap().data, b"dst-different!");
  assert!(matches!(src.head(&k_ok).await, Err(ObjErr::NotFound)));
  assert_eq!(dst.get(&k_ok).await.unwrap().data, b"migrates-cleanly");
}

#[hio::test]
async fn o08_rebalance_makes_zero_progress_when_delete_always_conflicts() {
  let src = SpyMemStore::new();
  src.hooks.delete_always_conflict.set(true);
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());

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
  let mut ckpt = RebalanceCheckpoint::default();
  let mut moved = 0_usize;
  loop {
    let pass = reb
      .rebalance_stream_resumable(&src, &dst, &switch, "stall/", &mut ckpt)
      .await
      .unwrap();
    moved = moved.saturating_add(pass.migrated + pass.cleaned_up);
    if ckpt.completed {
      break;
    }
  }
  assert_eq!(moved, 0);
  assert!(
    !src
      .list_page(&ListPageReq::prefix("stall/", 1))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );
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
}

#[hio::test]
async fn gv1_17_prefix_rebalance_skips_readback_persists_checkpoint_and_paces_budget() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());

  for i in 0..3_u32 {
    let k = ObjKey::parse(&format!("gv1_17/obj_{i:02}")).unwrap();
    let v = vec![0x33_u8 + i as u8; 4096];
    src.put(&k, &v, PutCond::if_absent()).await.unwrap();
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 2,
    max_byte_per_pass: 64 * 1024,
  });
  let ckpt_key = ObjKey::parse("sys/pool/rebalance/ckpt").unwrap();
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 1024 * 1024,
    rate_byte_per_sec: Some(1024 * 1024),
    ..HealBudgetCfg::default()
  });

  let (ckpt1, s1) = reb
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert_eq!(s1.migrated, 2);
  assert_eq!(dst.hooks.get_cnt.get(), 0);
  assert!(!ckpt1.completed);
  assert_eq!(budget.obj_cnt(), 2);

  let reloaded = reb
    .load_checkpoint(&meta, &ckpt_key)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(reloaded.batch_cnt, 1);
  assert_eq!(reloaded.total.migrated, 2);

  let (ckpt2, s2) = reb
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert!(ckpt2.completed);
  assert_eq!(s2.migrated, 1);
  assert_eq!(dst.hooks.get_cnt.get(), 0);
  assert!(
    src
      .list_page(&ListPageReq::prefix("gv1_17/", 1))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );
}

#[hio::test]
async fn gv1_17_heal_budget_hard_cap_holds_across_batches_and_stream_rebalance() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  for i in 0..3_u32 {
    let k = ObjKey::parse(&format!("gv1_17/cap/k{i}")).unwrap();
    src
      .put(&k, &vec![0x41_u8; 4096], PutCond::if_absent())
      .await
      .unwrap();
  }

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 1,
    max_byte_per_pass: 64 * 1024,
  });
  let mut ckpt = RebalanceCheckpoint::default();
  // Hard budget allows exactly 1.5 x 4096 bytes -> batch 1 moves 1 object (4096 B),
  // batch 2 (`stats.migrated == 0`, `remaining_rebuild_byte() == 2048 < 4096`) must NOT bypass.
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 6144,
    ..HealBudgetCfg::default()
  });

  let s1 = reb
    .rebalance_prefix_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/cap/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s1.migrated, 1);
  assert_eq!(budget.rebuilt_byte(), 4096);

  let s2 = reb
    .rebalance_prefix_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/cap/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s2.migrated, 0);
  assert_eq!(budget.rebuilt_byte(), 4096);

  // Also verify streaming rebalance obeys HealBudget hard limit (`rebuilt_byte` stays <= 6144).
  let s3 = reb
    .rebalance_stream_budgeted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/cap/"),
      &mut ckpt,
      &mut budget,
    )
    .await
    .unwrap();
  assert_eq!(s3.migrated, 0);
  assert_eq!(budget.rebuilt_byte(), 4096);
}

#[hio::test]
async fn gv1_17_dst_conflict_and_recovery_confirm_by_metadata_without_readback() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  let k_conflict = ObjKey::parse("gv1_17/meta/conflict").unwrap();
  let src_val = b"source-payload-1".to_vec();
  let dst_val = b"dst-different--1".to_vec();
  assert_eq!(src_val.len(), dst_val.len());
  src
    .put(&k_conflict, &src_val, PutCond::if_absent())
    .await
    .unwrap();
  dst
    .put(&k_conflict, &dst_val, PutCond::if_absent())
    .await
    .unwrap();

  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 4,
    max_byte_per_pass: 64 * 1024,
  });
  let conflict_stats = reb
    .rebalance_prefix_checked(&src, &dst, &switch, "gv1_17/meta/")
    .await
    .unwrap();
  assert_eq!(conflict_stats.conflicts, 1);
  assert_eq!(conflict_stats.migrated, 0);
  // Metadata digest comparison rejects the conflict with zero destination payload reads.
  assert_eq!(dst.hooks.get_cnt.get(), 0);
  assert_eq!(dst.hooks.get_stream_cnt.get(), 0);

  let mut stream_ckpt = RebalanceCheckpoint {
    stream_chunk_byte: 4096,
    ..RebalanceCheckpoint::default()
  };
  let stream_stats = reb
    .rebalance_stream_resumable(&src, &dst, &switch, "gv1_17/meta/", &mut stream_ckpt)
    .await
    .unwrap();
  assert_eq!(stream_stats.conflicts, 1);
  assert_eq!(stream_stats.migrated, 0);
  assert_eq!(dst.hooks.get_cnt.get(), 0);
  assert_eq!(dst.hooks.get_stream_cnt.get(), 0);
  assert_eq!(src.get(&k_conflict).await.unwrap().data, src_val);
  assert_eq!(dst.get(&k_conflict).await.unwrap().data, dst_val);

  // Recovery path: a committed switch plus metadata-matching destination cleans up the pinned
  // source generation without reading the destination payload back.
  let src_rec = SpyMemStore::new();
  let dst_rec = SpyMemStore::new();
  let switch_rec = StoreLocatorSwitch::new(MemObjStore::new());
  let k_rec = ObjKey::parse("gv1_17/meta/recover").unwrap();
  let val = b"recovery-payload".to_vec();
  let src_meta = src_rec
    .put(&k_rec, &val, PutCond::if_absent())
    .await
    .unwrap();
  let dst_meta = dst_rec
    .put(&k_rec, &val, PutCond::if_absent())
    .await
    .unwrap();
  switch_rec
    .commit_switch(&SwitchCommit {
      key: k_rec.clone(),
      src_version: src_meta.version,
      src_epoch: src_meta.epoch,
      dst_version: dst_meta.version,
      size_byte: src_meta.size_byte,
      checksum: src_meta.checksum,
    })
    .await
    .unwrap();
  let rec_stats = reb
    .rebalance_prefix_checked(&src_rec, &dst_rec, &switch_rec, "gv1_17/meta/")
    .await
    .unwrap();
  assert_eq!(rec_stats.cleaned_up, 1);
  assert_eq!(rec_stats.migrated, 0);
  assert_eq!(dst_rec.hooks.get_cnt.get(), 0);
  assert!(matches!(src_rec.head(&k_rec).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn gv1_17_persisted_checkpoint_survives_budget_stop_and_resumes_without_rescan() {
  let src = SpyMemStore::new();
  let dst = SpyMemStore::new();
  let meta = MemObjStore::new();
  let switch = StoreLocatorSwitch::new(MemObjStore::new());
  for i in 0..3_u32 {
    let k = ObjKey::parse(&format!("gv1_17/resume/k{i}")).unwrap();
    src
      .put(&k, &vec![0x5a_u8 + i as u8; 4096], PutCond::if_absent())
      .await
      .unwrap();
  }

  let ckpt_key = ObjKey::parse("sys/pool/rebalance/gv1_17").unwrap();
  let reb = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 1,
    max_byte_per_pass: 64 * 1024,
  });
  let mut budget = HealBudget::new(HealBudgetCfg {
    max_byte_per_pass: 6144,
    ..HealBudgetCfg::default()
  });

  let (ckpt1, s1) = reb
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/resume/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert_eq!(s1.migrated, 1);
  assert_eq!(
    ckpt1.next_cursor.as_ref().map(|c| c.as_str()),
    Some("gv1_17/resume/k0")
  );
  assert_eq!(budget.rebuilt_byte(), 4096);

  // The budget stops the next batch before consuming any object: the persisted cursor must stay
  // pinned at the last completed key instead of rewinding to the prefix start.
  let (ckpt2, s2) = reb
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/resume/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert_eq!(s2.migrated, 0);
  assert_eq!(
    ckpt2.next_cursor.as_ref().map(|c| c.as_str()),
    Some("gv1_17/resume/k0")
  );
  assert_eq!(budget.rebuilt_byte(), 4096);
  assert_eq!(ckpt2.batch_cnt, 2);

  // Restart with a fresh rebalancer instance and a fresh pass budget: resume from the persisted
  // cursor without rescanning already-migrated keys.
  let restarted = PoolRebalancer::new(RebalanceCfg {
    max_obj_per_pass: 1,
    max_byte_per_pass: 64 * 1024,
  });
  budget.reset_pass();
  let (ckpt3, s3) = restarted
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/resume/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert_eq!(s3.migrated, 1);
  assert_eq!(ckpt3.total.migrated, 2);
  assert_eq!(ckpt3.batch_cnt, 3);
  assert_eq!(
    ckpt3.next_cursor.as_ref().map(|c| c.as_str()),
    Some("gv1_17/resume/k1")
  );
  let k0 = ObjKey::parse("gv1_17/resume/k0").unwrap();
  assert!(matches!(src.head(&k0).await, Err(ObjErr::NotFound)));

  budget.reset_pass();
  let (ckpt4, s4) = restarted
    .rebalance_prefix_persisted(
      RebalanceTarget::new(&src, &dst, &switch, "gv1_17/resume/"),
      (&meta, &ckpt_key),
      Some(&mut budget),
    )
    .await
    .unwrap();
  assert_eq!(s4.migrated, 1);
  assert_eq!(ckpt4.total.migrated, 3);
  assert!(ckpt4.completed);
  assert_eq!(dst.hooks.get_cnt.get(), 0);

  let reloaded = restarted
    .load_checkpoint(&meta, &ckpt_key)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(reloaded.total.migrated, 3);
  assert!(reloaded.completed);
}
