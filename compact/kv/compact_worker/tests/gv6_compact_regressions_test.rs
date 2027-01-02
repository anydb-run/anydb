//! Regression tests for GV6_19, GV6_44, and GV8_22 in `anydb_kv_compact_worker`.

use core::{cell::Cell, error::Error, future::Future};
use std::rc::Rc;

use anydb_kv_compact_spi::{
  CompactionRange, CompactionsStore, PlanJobOpts, SubcompactionCheckpoint,
};
use anydb_kv_compact_worker::{
  CompactStreamCfg, CompactionWorker, SafeGc, ScopeGcTracker, SpaceEntryKind, SpaceKey,
  SpaceKeyClassifier, SpaceUsageDelta, WorkerCfg, WorkerOutcome, bottommost_usage_key,
  decode_bottommost_usage_report, encode_bottommost_usage_report, encode_ord_space_key,
  sst_obj_key, stream_compact_with_tier_and_usage,
};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, MIN_BLOCK_SIZE, Manifest, SstBuilder, encode_manifest,
  shard_manifest_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, JobId, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;

type TestResult = Result<(), Box<dyn Error>>;

struct NoopClassifier;
impl SpaceKeyClassifier for NoopClassifier {
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

const fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

fn encode_mvcc_key(user_key: &[u8], ts: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user_key.len() + 13);
  out.extend_from_slice(user_key);
  let hlc = tso_to_hlc_u64(ts);
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

#[derive(Clone, Default)]
struct CountingPendingObjStore {
  inner: MemObjStore,
  pending_put_cnt: Rc<Cell<usize>>,
}

impl ObjStreamStore for CountingPendingObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for CountingPendingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().ends_with("/gc_pending.acmp") {
      self.pending_put_cnt.set(self.pending_put_cnt.get() + 1);
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn gv6_19_bottommost_usage_excludes_mvcc_tombstones_history_and_trailers() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "50";
    let shard = ShardId::new(50);

    let live_uk = encode_ord_space_key(1, 10, 200, SpaceEntryKind::Data, b"row_live");
    let dead_uk = encode_ord_space_key(1, 10, 200, SpaceEntryKind::Data, b"row_dead");
    let shadowed_uk = encode_ord_space_key(1, 10, 200, SpaceEntryKind::Data, b"row_shadowed");

    let latest_payload = b"latest_v2_payload".to_vec();
    let mut latest_mvcc = latest_payload.clone();
    latest_mvcc.push(0x01);

    let mut old_mvcc = b"older_v1_payload".to_vec();
    old_mvcc.push(0x01);

    let mut shadowed_old_mvcc = b"shadowed_old_payload".to_vec();
    shadowed_old_mvcc.push(0x01);

    let mut entries = vec![
      (
        encode_mvcc_key(&live_uk, ts_ms(200)),
        EntryKind::Put,
        latest_mvcc,
      ),
      (
        encode_mvcc_key(&live_uk, ts_ms(150)),
        EntryKind::Put,
        old_mvcc,
      ),
      (
        encode_mvcc_key(&live_uk, ts_ms(100)),
        EntryKind::Put,
        vec![0x00],
      ),
      (
        encode_mvcc_key(&dead_uk, ts_ms(100)),
        EntryKind::Put,
        vec![0x00],
      ),
      (
        encode_mvcc_key(&shadowed_uk, ts_ms(200)),
        EntryKind::Put,
        vec![0x00],
      ),
      (
        encode_mvcc_key(&shadowed_uk, ts_ms(150)),
        EntryKind::Put,
        shadowed_old_mvcc,
      ),
    ];
    entries.sort_by(|a, b| FilterKeyDomain::UserKeyPrefix.cmp_keys(&a.0, &b.0));

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(0)?
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    for (k, kind, v) in &entries {
      builder.push(k, *kind, v)?;
    }
    let built = builder.finish()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 10);
    let job = store
      .plan_job_at_safe_point(
        PlanJobOpts {
          shard,
          input_sst_li: vec![SstId(1)],
          target_level: 6,
          fence: CompactionManifestFence {
            compactor_epoch: Epoch(1),
            manifest_ver: 10,
            min_l0_ulid_ms: 10,
          },
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li: vec![(0, SstId(1))],
          now_ms: 100,
        },
        Some(ts_ms(100)),
      )
      .await?;

    let mut worker = CompactionWorker::new(
      store,
      WorkerCfg {
        worker_id: "w-gv6-19".into(),
        bottommost_level: 6,
        next_output_sst_id: 100,
      },
    );
    let WorkerOutcome::Compacted { job_id, .. } = worker.run_once(110).await? else {
      return Err("expected Compacted outcome".into());
    };
    assert_eq!(job_id, job.id);

    let usage_key = bottommost_usage_key(scope, job.id)?;
    let raw = obj.get(&usage_key).await?;
    let (decoded_id, deltas) = decode_bottommost_usage_report(&raw.data)?;
    assert_eq!(decoded_id, job.id);
    assert_eq!(
      deltas,
      vec![SpaceUsageDelta {
        space: SpaceKey {
          space_kind: 1,
          org_id: 10,
          space_id: 200,
        },
        data_byte: (live_uk.len() + latest_payload.len()) as u64,
        meta_byte: 0,
        obj_cnt: 1,
      }]
    );
    Ok(())
  }))
}

#[test]
fn gv6_19_resumed_bottommost_job_emits_exact_ausg_matching_single_pass() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope = "51";
    let shard = ShardId::new(51);

    let mut rows = Vec::new();
    for i in 0_u32..120 {
      let uk = encode_ord_space_key(
        1,
        20,
        300,
        SpaceEntryKind::Data,
        format!("k:{i:04}").as_bytes(),
      );
      let val = vec![(i & 0xff) as u8; 256];
      rows.push((uk, EntryKind::Put, val));
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    for (k, kind, v) in &rows {
      builder.push(k, *kind, v)?;
    }
    let built = builder.finish()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 20);
    let fence = CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 20,
      min_l0_ulid_ms: 20,
    };

    // Baseline single-pass multi-part job.
    let job_a = store
      .plan_job_with_meta(PlanJobOpts {
        shard,
        input_sst_li: vec![SstId(1)],
        target_level: 6,
        fence,
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 8 * 1024,
        can_drop_tombstones: true,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 200,
      })
      .await?;
    let mut w_a = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-single".into(),
        bottommost_level: 6,
        next_output_sst_id: 200,
      },
    );
    let WorkerOutcome::Compacted { .. } = w_a.run_once(210).await? else {
      return Err("expected baseline Compacted".into());
    };
    let baseline_deltas = decode_bottommost_usage_report(
      &obj.get(&bottommost_usage_key(scope, job_a.id)?).await?.data,
    )?
    .1;

    let st = store.load_state().await?;
    let done_a = st
      .job_li
      .iter()
      .find(|j| j.id == job_a.id)
      .ok_or("missing job_a")?;
    assert!(done_a.output_sst_li.len() >= 2);
    let part1_id = done_a.output_sst_li[0];
    let rec_a = store.load_record().await?;
    let ext_a = rec_a
      .job_ext_li
      .iter()
      .find(|e| e.job_id == job_a.id)
      .ok_or("missing ext_a")?;
    let resume_key = ext_a
      .checkpoint
      .as_ref()
      .and_then(|c| c.resume_after_key.clone())
      .ok_or("expected part1 resume_after_key")?;
    // Actually use a real mid-job split key by reading the first half boundary key from rows.
    let _ = resume_key;
    let part1_meta_end = encode_ord_space_key(1, 20, 300, SpaceEntryKind::Data, b"k:0059");
    let _ = part1_meta_end;

    // Build part 1 SST up to k:0059 and resume from k:0059 via SubcompactionCheckpoint.
    let mut p1_builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(6)?;
    for (k, kind, v) in &rows[..60] {
      p1_builder.push(k, *kind, v)?;
    }
    let p1_built = p1_builder.finish()?;
    let p1_sst = SstId(500);
    obj
      .put(
        &sst_obj_key(scope, p1_sst)?,
        &p1_built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let job_b = store
      .plan_job_with_meta(PlanJobOpts {
        shard,
        input_sst_li: vec![SstId(1)],
        target_level: 6,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 21,
          min_l0_ulid_ms: 21,
        },
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 8 * 1024,
        can_drop_tombstones: true,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 220,
      })
      .await?;
    let claimed_b = store.claim_job("w-crash", 225).await?.ok_or("claim b")?;
    store
      .checkpoint_subcompaction(
        claimed_b.id,
        "w-crash",
        claimed_b.epoch,
        CompactProgress {
          job_id: claimed_b.id,
          processed_byte: p1_built.bytes.len() as u64,
          total_byte: p1_built.bytes.len() as u64,
          output_sst_li: vec![p1_sst],
          updated_ms: 230,
        },
        SubcompactionCheckpoint {
          resume_after_key: Some(rows[59].0.clone()),
          flushed_output_sst_li: vec![p1_sst],
          processed_entry_cnt: 60,
          flushed_byte: p1_built.bytes.len() as u64,
        },
      )
      .await?;
    store.release_worker_jobs("w-crash").await?;

    let mut w_b = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-resume".into(),
        bottommost_level: 6,
        next_output_sst_id: 600,
      },
    );
    let WorkerOutcome::Compacted { .. } = w_b.run_once(240).await? else {
      return Err("expected resumed Compacted".into());
    };
    let resumed_deltas = decode_bottommost_usage_report(
      &obj.get(&bottommost_usage_key(scope, job_b.id)?).await?.data,
    )?
    .1;
    assert_eq!(resumed_deltas, baseline_deltas);
    let _ = part1_id;
    Ok(())
  }))
}

#[test]
fn gv6_19_and_gv8_22_usage_encode_and_stream_compact_clean() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let job_id = JobId::new(19).ok_or("job id")?;
    let encoded = encode_bottommost_usage_report(job_id, &[])?;
    assert_eq!(
      decode_bottommost_usage_report(&encoded)?,
      (job_id, Vec::new())
    );

    let obj = MemObjStore::new();
    let scope = "52";
    let shard = ShardId::new(52);
    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    builder.push(b"a", EntryKind::Put, b"val_a")?;
    let built = builder.finish()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let store = CompactionsStore::new(obj, scope).with_manifest_fence(1, 1);
    let _ = store
      .plan_job_with_meta(PlanJobOpts {
        shard,
        input_sst_li: vec![SstId(1)],
        target_level: 1,
        fence: CompactionManifestFence {
          compactor_epoch: Epoch(1),
          manifest_ver: 1,
          min_l0_ulid_ms: 1,
        },
        tier_spec: None,
        key_range: CompactionRange::full(),
        max_output_bytes: 0,
        can_drop_tombstones: false,
        input_level_li: vec![(0, SstId(1))],
        now_ms: 10,
      })
      .await?;
    let claimed = store.claim_job("w-stream", 20).await?.ok_or("claim")?;
    // Verify stream_compact_with_tier_and_usage no longer leaks job.heartbeat_ms into mono clock.
    let out = stream_compact_with_tier_and_usage(
      &store,
      &claimed,
      CompactStreamCfg {
        worker_id: "w-stream",
        bottommost_level: 6,
        tier_cfg: None,
        key_range: None,
      },
      &NoopClassifier,
      |_| {},
    )
    .await?;
    assert!(out.is_some());
    Ok(())
  }))
}

#[test]
fn gv6_44_gc_tracker_dirty_gen_skips_clean_and_syncs_dirty() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = CountingPendingObjStore::default();
    let scope = "53";
    let manifest = Manifest {
      shard_id: 53,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 100,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: Vec::new(),
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(53))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    builder.push(b"k1", EntryKind::Put, b"v1")?;
    let built = builder.finish()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 1);
    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::default();

    // Sweep 1: observes orphan SstId(1) -> dirty_gen advances -> writes gc_pending.acmp.
    let _ = gc.sweep_scope_if_manifest(100, 1000, &mut tracker).await?;
    assert_eq!(obj.pending_put_cnt.get(), 1);

    // Sweep 2: same orphan set -> dirty_gen == persisted_gen -> skips redundant write.
    let _ = gc.sweep_scope_if_manifest(200, 1000, &mut tracker).await?;
    assert_eq!(obj.pending_put_cnt.get(), 1);

    // Add second orphan SST -> dirty_gen advances -> syncs gc_pending.acmp again.
    obj
      .put(
        &sst_obj_key(scope, SstId(2))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;
    let _ = gc.sweep_scope_if_manifest(300, 1000, &mut tracker).await?;
    assert_eq!(obj.pending_put_cnt.get(), 2);
    Ok(())
  }))
}

#[test]
fn gv6_55_gc_pending_single_pass_bound_and_roundtrip() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = CountingPendingObjStore::default();
    let scope = "55";
    let manifest = Manifest {
      shard_id: 55,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: 25_000,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: Vec::new(),
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(55))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    builder.push(b"k1", EntryKind::Put, b"v1")?;
    let built = builder.finish()?;
    for id in 1..=17_000_u64 {
      obj
        .put(
          &sst_obj_key(scope, SstId(id))?,
          &built.bytes,
          PutCond::if_absent(),
        )
        .await?;
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 1);
    let gc = SafeGc::new(store);
    let mut tracker = ScopeGcTracker::new(20_000).with_scope_quota(20_000);
    let rep1 = gc
      .sweep_scope_if_manifest(100, 500, &mut tracker)
      .await?
      .ok_or("missing round 1 report")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert_eq!(obj.pending_put_cnt.get(), 1);
    let pending_bytes = obj
      .get(&ObjKey::parse(&format!(
        "compactions/{scope}/gc_pending.acmp"
      ))?)
      .await?
      .data;
    assert!(pending_bytes.len() <= 256 * 1024);
    assert_eq!(&pending_bytes[..4], b"AGCP");
    assert_eq!(u16::from_le_bytes([pending_bytes[4], pending_bytes[5]]), 1);

    // Fresh tracker after simulated restart must hydrate the bounded entries and reclaim them.
    let mut restarted = ScopeGcTracker::new(20_000).with_scope_quota(20_000);
    let rep2 = gc
      .sweep_scope_if_manifest(650, 500, &mut restarted)
      .await?
      .ok_or("missing round 2 report")?;
    assert!(!rep2.deleted_sst_li.is_empty());

    // Corrupting gc_pending.acmp with an unknown incompat_flags bit or trailing bytes must fail cleanly.
    let pending_key = ObjKey::parse(&format!("compactions/{scope}/gc_pending.acmp"))?;
    let mut bad_incompat = pending_bytes.clone();
    bad_incompat[10..12].copy_from_slice(
      &(anydb_kv_compact_spi::INCOMPAT_CANONICAL_STRICT | (1 << 11)).to_le_bytes(),
    );
    let hdr_crc = crc32c_simd::crc32c(&bad_incompat[..20]);
    bad_incompat[20..24].copy_from_slice(&hdr_crc.to_le_bytes());
    obj
      .put(&pending_key, &bad_incompat, PutCond::overwrite())
      .await?;
    let mut bad_tracker = ScopeGcTracker::default();
    assert!(matches!(
      gc.sweep_scope_if_manifest(700, 500, &mut bad_tracker).await,
      Err(CompactErr::CorruptFormat)
    ));

    let mut trailing = pending_bytes;
    trailing.push(0x42);
    obj
      .put(&pending_key, &trailing, PutCond::overwrite())
      .await?;
    assert!(matches!(
      gc.sweep_scope_if_manifest(700, 500, &mut bad_tracker).await,
      Err(CompactErr::CorruptFormat)
    ));
    Ok(())
  }))
}

#[test]
fn gv11_18_incompressible_gc_pending_encodes_in_single_pass_and_put() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = CountingPendingObjStore::default();
    let scope = "1118";
    let manifest = Manifest {
      shard_id: 1118,
      epoch: 1,
      edit_seq: 1,
      next_sst_id: u64::MAX,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: Vec::new(),
      checkpoints: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    obj
      .put(
        &ObjKey::parse(&shard_manifest_key(1118))?,
        &encode_manifest(&manifest)?,
        PutCond::overwrite(),
      )
      .await?;

    let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    builder.push(b"k1", EntryKind::Put, b"v1")?;
    let built = builder.finish()?;
    // 17,000 high-entropy 63-bit SST IDs that defeat planar/delta compression
    // and previously triggered a 14-iteration binary-search re-encode loop.
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    for _ in 0..17_000_u64 {
      state ^= state >> 12;
      state ^= state << 25;
      state ^= state >> 27;
      let raw = state.wrapping_mul(0x2545_F491_4F6C_DD1D);
      let id = (raw & !(1_u64 << 63)) | 1;
      obj
        .put(
          &sst_obj_key(scope, SstId(id))?,
          &built.bytes,
          PutCond::if_absent(),
        )
        .await?;
    }

    let mut tracker = ScopeGcTracker::new(20_000).with_scope_quota(20_000);

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 1);
    let gc = SafeGc::new(store);
    let _ = gc
      .sweep_scope_if_manifest(100, 1_000_000, &mut tracker)
      .await?;
    assert_eq!(obj.pending_put_cnt.get(), 1);
    let pending_bytes = obj
      .get(&ObjKey::parse(&format!(
        "compactions/{scope}/gc_pending.acmp"
      ))?)
      .await?
      .data;
    assert!(pending_bytes.len() <= 256 * 1024);
    assert_eq!(&pending_bytes[..4], b"AGCP");
    Ok(())
  }))
}
