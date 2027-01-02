//! The same prefix-overlapping keys must survive planning, ACMP, merge and GC.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use core::{error::Error, mem::swap};

use anydb_kv_compact_sched::{
  CompactionPlanner, CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta as PlanMeta,
  SubcompactCfg, TierPolicy,
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, PlanJobOpts};
use anydb_kv_compact_worker::{
  CompactionWorker, SafeGc, ScopeGcTracker, WorkerCfg, WorkerOutcome,
  load_live_sst_snapshot_from_obj, sst_obj_key,
};
use anydb_kv_format::{
  EntryKind, FOOTER_LEN, FilterKeyDomain, Manifest, SstBuilder, SstFilterRef, SstFooter, SstMeta,
  VersionEdit, encode_manifest, encode_version_edit, manifest_edit_key, shard_manifest_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, SstId};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use hio::Runtime;
use sst_decode::decode_sst;

const DOMAIN: FilterKeyDomain = FilterKeyDomain::UserKeyPrefix;
const SCOPE: &str = "shard/906";
type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn key(user: &[u8], ts: u64) -> Vec<u8> {
  let mut k = user.to_vec();
  k.extend_from_slice(&(!ts).to_be_bytes());
  k.extend_from_slice(&[0xff; 4]);
  k.push(1);
  k
}

async fn seed(
  obj: &MemObjStore,
  id: u64,
  level: u8,
  keys: &[Vec<u8>],
  domain: FilterKeyDomain,
) -> TestResult<SstMeta> {
  let mut builder = SstBuilder::default()
    .with_level(level)?
    .with_key_domain(domain);
  for k in keys {
    builder.push(k, EntryKind::Put, &id.to_be_bytes())?;
  }
  let built = builder.finish()?;
  obj
    .put(
      &sst_obj_key(SCOPE, SstId(id))?,
      &built.bytes,
      PutCond::if_absent(),
    )
    .await?;
  Ok(SstMeta::new(
    id,
    level,
    (built.min_key, built.max_key),
    built.bytes.len() as u64,
    built.entry_cnt,
    domain,
  ))
}

fn plan_meta(meta: &SstMeta) -> PlanMeta {
  PlanMeta {
    id: SstId(meta.sst_id),
    level: meta.level,
    size_byte: meta.size_byte,
    entry_cnt: meta.entry_cnt,
    tombstone_cnt: 0,
    min_key: meta.min_key.clone(),
    max_key: meta.max_key.clone(),
  }
}

fn worker(store: CompactionsStore<MemObjStore>) -> CompactionWorker<MemObjStore> {
  CompactionWorker::new(
    store,
    WorkerCfg {
      worker_id: "prefix-order".into(),
      bottommost_level: 6,
      next_output_sst_id: 20,
    },
  )
}

#[test]
fn mvcc_checkpoint_edits_gc_and_partitioned_merge_agree() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let keys = [
      key(b"a", 2),
      key(b"a", 1),
      key(b"a\0", 1),
      key(b"a\0\0", 1),
      key(b"a\x01", 1),
      key(b"ab", 1),
    ];
    let a = seed(&obj, 1, 0, &keys[..4], DOMAIN).await?;
    let b = seed(&obj, 2, 0, &keys[2..], DOMAIN).await?;
    let deep = seed(&obj, 3, 2, &keys[3..4], DOMAIN).await?;
    let snap = LevelSnapshot {
      sst_li: [&a, &b, &deep].map(plan_meta).to_vec(),
    };
    let manifest = Manifest {
      shard_id: 906,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![a],
      checkpoints: vec![],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(906))?,
        &encode_manifest(&manifest)?,
        PutCond::if_absent(),
      )
      .await?;
    let edit = VersionEdit {
      shard_id: 906,
      epoch: 1,
      edit_seq: 2,
      next_sst_id: 4,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![b, deep],
      del_sst_id_li: vec![],
      add_checkpoints: vec![],
      del_checkpoint_id_li: vec![],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&manifest_edit_key(906, 2))?,
        &encode_version_edit(&edit)?,
        PutCond::if_absent(),
      )
      .await?;
    let mut live = load_live_sst_snapshot_from_obj(&obj, SCOPE)
      .await?
      .ok_or("missing live SSTs")?;
    live.live_sst_li.sort_unstable();
    assert_eq!(live.live_sst_li, [SstId(1), SstId(2), SstId(3)]);
    assert_eq!(live.manifest_ver, 2);

    let policy = SchedPolicy {
      l0_trigger_cnt: 2,
      ..SchedPolicy::default()
    };
    let planner = CompactionPlanner::new(policy, FilterKeyDomain::FullKey);
    assert!(planner.plan(&snap).is_none());
    let plan = planner
      .with_key_domain(DOMAIN)
      .plan(&snap)
      .ok_or("missing plan")?;
    assert!(!plan.can_drop_tombstones);
    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(2, 50);
    let scheduler = CompactionScheduler::new(store.clone(), policy, DOMAIN);
    let cfg = SubcompactCfg {
      target_subjob_cnt: 4,
      min_subcompaction_bytes: 1,
      max_output_sst_bytes: 0,
    };
    let (_, jobs) = scheduler
      .schedule_subcompactions(&snap.sst_li, cfg, Some(&TierPolicy::default()), 100)
      .await?
      .ok_or("missing subcompactions")?;
    assert_eq!(jobs.len(), 4);
    let mut runner = worker(store.clone());
    let mut parts = Vec::new();
    for _ in &jobs {
      let WorkerOutcome::Compacted {
        job_id,
        output_sst_id,
        ..
      } = runner.run_once(200).await?
      else {
        return Err("missing output".into());
      };
      let ext = store
        .load_job_ext(job_id)
        .await?
        .ok_or("missing job extension")?;
      assert_eq!(ext.tier_spec.ok_or("missing job tier")?.key_domain, DOMAIN);
      assert_eq!(ext.can_drop_tombstones, ext.part_idx != 2);
      let raw = obj.get(&sst_obj_key(SCOPE, output_sst_id)?).await?.data;
      let footer = SstFooter::decode(&raw[raw.len() - FOOTER_LEN..])?;
      let filter =
        SstFilterRef::decode(&raw[footer.filter_off as usize..footer.index_off as usize])?;
      assert_eq!(filter.key_domain(), DOMAIN);
      parts.push((ext.part_idx, decode_sst(&raw)?));
    }
    parts.sort_by_key(|part| part.0);
    let rows: Vec<_> = parts.into_iter().flat_map(|(_, p)| p).collect();
    assert_eq!(rows.len(), keys.len());
    for (i, row) in rows.iter().enumerate() {
      assert_eq!(row.key, keys[i]);
      let id = if i < 2 { 1_u64 } else { 2_u64 };
      assert_eq!(row.value, Some(id.to_be_bytes().to_vec()));
    }
    Ok(())
  }))
}

#[test]
fn mixed_physical_domains_fail_before_publishing_any_output() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let keys = [key(b"x", 1)];
    let first = seed(&obj, 1, 0, &keys, DOMAIN).await?;
    let second = seed(&obj, 2, 0, &keys, FilterKeyDomain::FullKey).await?;
    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 50);
    let policy = SchedPolicy {
      l0_trigger_cnt: 2,
      ..SchedPolicy::default()
    };
    let scheduler = CompactionScheduler::new(store.clone(), policy, DOMAIN);
    let snap = LevelSnapshot {
      sst_li: vec![plan_meta(&first), plan_meta(&second)],
    };
    scheduler
      .maybe_schedule_tiered(&snap, &TierPolicy::default(), 100)
      .await?
      .ok_or("missing job")?;
    let result = worker(store).run_once(200).await;
    assert!(
      matches!(result, Err(CompactErr::InvalidInput(_))),
      "{result:?}"
    );
    assert!(matches!(
      obj.head(&sst_obj_key(SCOPE, SstId(20))?).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

#[test]
fn partition_bounds_reject_empty_and_inverted_ranges_in_their_own_domain() {
  let expected_msg = "compaction range start_key must be strictly smaller than end_key";
  let mut range = CompactionRange {
    start_key: Some(key(b"a", 1)),
    end_key: Some(key(b"a\0", 1)),
  };
  assert!(matches!(
    range.validate(),
    Err(CompactErr::InvalidInput(ref msg)) if msg.as_ref() == expected_msg
  ));
  assert_eq!(
    range
      .validate_with_domain(DOMAIN)
      .map_err(|e| e.to_string()),
    Ok(())
  );
  swap(&mut range.start_key, &mut range.end_key);
  assert_eq!(range.validate().map_err(|e| e.to_string()), Ok(()));
  assert!(matches!(
    range.validate_with_domain(DOMAIN),
    Err(CompactErr::InvalidInput(ref msg)) if msg.as_ref() == expected_msg
  ));
  range.end_key.clone_from(&range.start_key);
  assert!(matches!(
    range.validate(),
    Err(CompactErr::InvalidInput(ref msg)) if msg.as_ref() == expected_msg
  ));
  assert!(matches!(
    range.validate_with_domain(DOMAIN),
    Err(CompactErr::InvalidInput(ref msg)) if msg.as_ref() == expected_msg
  ));
}

#[test]
fn exact_ff11_fe01_bounds_preserve_tombstones_across_worker_and_safegc() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let trailer = [
      0xff_u8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe, 0x01,
    ];
    let mut k_a = b"a".to_vec();
    k_a.extend_from_slice(&trailer);
    let mut k_a0 = b"a\0".to_vec();
    k_a0.extend_from_slice(&trailer);
    let mut k_a1 = b"a\x01".to_vec();
    k_a1.extend_from_slice(&trailer);
    let mut k_b = b"b".to_vec();
    k_b.extend_from_slice(&trailer);

    let obj = MemObjStore::new();
    let mut b0 = SstBuilder::default().with_level(0)?.with_key_domain(DOMAIN);
    b0.push(&k_a, EntryKind::Delete, &[])?;
    b0.push(&k_a0, EntryKind::Put, b"va0_old")?;
    let s0_built = b0.finish()?;
    obj
      .put(
        &sst_obj_key(SCOPE, SstId(1))?,
        &s0_built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let m0 = SstMeta::new(
      1,
      0,
      (s0_built.min_key, s0_built.max_key),
      s0_built.bytes.len() as u64,
      s0_built.entry_cnt,
      DOMAIN,
    );

    let mut b1 = SstBuilder::default().with_level(0)?.with_key_domain(DOMAIN);
    b1.push(&k_a0, EntryKind::Put, b"va0_new")?;
    b1.push(&k_b, EntryKind::Put, b"vb")?;
    let s1_built = b1.finish()?;
    obj
      .put(
        &sst_obj_key(SCOPE, SstId(2))?,
        &s1_built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let m1 = SstMeta::new(
      2,
      0,
      (s1_built.min_key, s1_built.max_key),
      s1_built.bytes.len() as u64,
      s1_built.entry_cnt,
      DOMAIN,
    );

    let mut b2 = SstBuilder::default().with_level(2)?.with_key_domain(DOMAIN);
    b2.push(&k_a0, EntryKind::Put, b"va0_deep")?;
    b2.push(&k_a1, EntryKind::Put, b"va1")?;
    let s2_built = b2.finish()?;
    obj
      .put(
        &sst_obj_key(SCOPE, SstId(3))?,
        &s2_built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let m2 = SstMeta::new(
      3,
      2,
      (s2_built.min_key, s2_built.max_key),
      s2_built.bytes.len() as u64,
      s2_built.entry_cnt,
      DOMAIN,
    );

    let manifest = Manifest {
      shard_id: 906,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![m0.clone(), m1.clone(), m2.clone()],
      checkpoints: vec![],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(906))?,
        &encode_manifest(&manifest)?,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 50);
    let policy = SchedPolicy {
      l0_trigger_cnt: 2,
      ..SchedPolicy::default()
    };
    let scheduler = CompactionScheduler::new(store.clone(), policy, DOMAIN);
    let snap = LevelSnapshot {
      sst_li: vec![plan_meta(&m0), plan_meta(&m1), plan_meta(&m2)],
    };
    let job = scheduler
      .maybe_schedule(&snap, 100)
      .await?
      .ok_or("expected L0->L1 job")?;
    let ext = store.load_job_ext(job.id).await?.ok_or("missing ext")?;
    assert!(!ext.can_drop_tombstones);

    let mut runner = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "prefix-order".into(),
        bottommost_level: 1,
        next_output_sst_id: 20,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = runner.run_once(200).await? else {
      return Err("expected compacted output".into());
    };
    let out_raw = obj.get(&sst_obj_key(SCOPE, output_sst_id)?).await?.data;
    let decoded = decode_sst(&out_raw)?;
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded[0].key, k_a);
    assert_eq!(decoded[0].value, None);
    assert_eq!(decoded[1].key, k_a0);
    assert_eq!(decoded[1].value.as_deref(), Some(b"va0_new".as_slice()));
    assert_eq!(decoded[2].key, k_b);
    assert_eq!(decoded[2].value.as_deref(), Some(b"vb".as_slice()));

    let mut tracker = ScopeGcTracker::default();
    let gc = SafeGc::new(store);
    let rep = gc
      .sweep_scope_if_manifest(1_000, 0, &mut tracker)
      .await?
      .ok_or("expected manifest gc report")?;
    assert!(rep.deleted_sst_li.is_empty());
    assert_eq!(rep.kept_cnt, 4);
    Ok(())
  }))
}

#[test]
fn job_domain_mismatch_with_input_ssts_fails_before_publishing_output() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let input = seed(&obj, 1, 0, &[key(b"x", 1)], FilterKeyDomain::FullKey).await?;
    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 50);
    let scheduler = CompactionScheduler::new(
      store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 1,
        ..SchedPolicy::default()
      },
      DOMAIN,
    );
    let snap = LevelSnapshot {
      sst_li: vec![plan_meta(&input)],
    };
    let job = scheduler
      .maybe_schedule_tiered(
        &snap,
        &TierPolicy {
          key_domain: DOMAIN,
          ..TierPolicy::default()
        },
        100,
      )
      .await?
      .ok_or("expected scheduled job")?;
    let ext = store.load_job_ext(job.id).await?.ok_or("missing ext")?;
    assert_eq!(ext.tier_spec.ok_or("missing job tier")?.key_domain, DOMAIN);
    let result = worker(store).run_once(200).await;
    assert!(
      matches!(result, Err(CompactErr::InvalidInput(_))),
      "{result:?}"
    );
    assert!(matches!(
      obj.head(&sst_obj_key(SCOPE, SstId(20))?).await,
      Err(ObjErr::NotFound)
    ));
    Ok(())
  }))
}

#[test]
fn incremental_edit_with_ff11_fe01_bounds_loads_and_gc_keeps_live() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let trailer = [
      0xff_u8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xfe, 0x01,
    ];
    let mut k_a = b"a".to_vec();
    k_a.extend_from_slice(&trailer);
    let mut k_a0 = b"a\0".to_vec();
    k_a0.extend_from_slice(&trailer);

    let obj = MemObjStore::new();
    let input = seed(&obj, 1, 0, &[k_a, k_a0], DOMAIN).await?;
    let edit = VersionEdit {
      shard_id: 906,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: vec![input],
      del_sst_id_li: vec![],
      add_checkpoints: vec![],
      del_checkpoint_id_li: vec![],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&manifest_edit_key(906, 1))?,
        &encode_version_edit(&edit)?,
        PutCond::if_absent(),
      )
      .await?;
    let live = load_live_sst_snapshot_from_obj(&obj, SCOPE)
      .await?
      .ok_or("missing live SSTs")?;
    assert_eq!(live.live_sst_li, [SstId(1)]);
    assert_eq!(live.manifest_ver, 1);

    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 50);
    let mut tracker = ScopeGcTracker::default();
    let rep = SafeGc::new(store)
      .sweep_scope_if_manifest(1_000, 0, &mut tracker)
      .await?
      .ok_or("expected manifest gc report")?;
    assert!(rep.deleted_sst_li.is_empty());
    assert_eq!(rep.kept_cnt, 1);
    Ok(())
  }))
}

#[test]
fn ul1_06_user_key_prefix_physical_delete_kept_without_safe_point() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let k_del = key(b"a", 500);
    let k_live = key(b"b", 400);

    let obj = MemObjStore::new();
    let mut b = SstBuilder::default().with_level(2)?.with_key_domain(DOMAIN);
    b.push(&k_del, EntryKind::Delete, &[])?;
    b.push(&k_live, EntryKind::Put, b"val-b")?;
    let built = b.finish()?;
    obj
      .put(
        &sst_obj_key(SCOPE, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let meta = SstMeta::new(
      1,
      2,
      (built.min_key, built.max_key),
      built.bytes.len() as u64,
      built.entry_cnt,
      DOMAIN,
    );
    let manifest = Manifest {
      shard_id: 906,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 2,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: vec![meta],
      checkpoints: vec![],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(906))?,
        &encode_manifest(&manifest)?,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), SCOPE).with_manifest_fence(1, 50);
    let fence = store.load_state().await?.manifest_fence;
    let _job = store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard: store.shard(),
          input_sst_li: vec![SstId(1)],
          target_level: 2,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li: vec![(2, SstId(1))],
          now_ms: 100,
        },
        None,
      )
      .await?;

    let mut runner = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "prefix-phys-del".into(),
        bottommost_level: 2,
        next_output_sst_id: 10,
      },
    );
    let WorkerOutcome::Compacted { output_sst_id, .. } = runner.run_once(200).await? else {
      return Err("expected compacted output SST".into());
    };
    let out_raw = obj.get(&sst_obj_key(SCOPE, output_sst_id)?).await?.data;
    let decoded = decode_sst(&out_raw)?;
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].key, k_del);
    assert_eq!(decoded[0].value, None);
    assert_eq!(decoded[1].key, k_live);
    assert_eq!(decoded[1].value.as_deref(), Some(b"val-b".as_slice()));
    Ok(())
  }))
}
