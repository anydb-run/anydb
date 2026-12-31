//! Regression tests for `R2L7_05` and `M07`: wiring `BottommostSpaceAcc` into production
//! `execute_one_job`, verifying zero extra SST I/O, fenced `.ausg` persistence, and exact
//! space-ledger reconciliation across `OrdSpaceClassifier` and `KeyspacePrefixClassifier` keys.

use core::{cell::Cell, fmt::Display, future::Future};
use std::{collections::BTreeMap, rc::Rc, time::Duration};

use anydb_kv_compact_spi::{
  CompactionRange, CompactionsStore, PlanJobOpts, SubcompactionCheckpoint,
};
use anydb_kv_compact_worker::{
  CompactionWorker, GcLoopCfg, LocalNotify, LoopCfg, SpaceEntryKind, SpaceKey, SpaceUsageDelta,
  USAGE_REPORT_MAGIC, USAGE_REPORT_VER, WorkerCfg, WorkerOutcome, bottommost_usage_key,
  decode_bottommost_usage_report, decode_ord_space_key, encode_bottommost_usage_report,
  encode_ord_space_key, run_worker_and_gc_loop, sst_obj_key,
};
use anydb_kv_format::{
  EntryKind, FilterKeyDomain, Manifest, SstBuilder, SstMeta, encode_manifest, shard_manifest_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactScheduler, CompactionJobState, CompactionManifestFence,
  GcWatermark, PublishedManifestProof, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, JobId, KeyspaceId, ShardId};
use crc32c_simd::crc32c;
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
};

trait ErrCtx<T> {
  fn ctx(self, what: &str) -> Result<T, String>;
}

impl<T, E: Display> ErrCtx<T> for Result<T, E> {
  fn ctx(self, what: &str) -> Result<T, String> {
    self.map_err(|e| format!("{what}: {e}"))
  }
}

#[derive(Clone, Default)]
struct SstIoCounter {
  inner: MemObjStore,
  sst_get_cnt: Rc<Cell<u64>>,
  sst_range_cnt: Rc<Cell<u64>>,
  sst_read_bytes: Rc<Cell<u64>>,
}

impl SstIoCounter {
  fn reset(&self) {
    self.sst_get_cnt.set(0);
    self.sst_range_cnt.set(0);
    self.sst_read_bytes.set(0);
  }
}

impl ObjStreamStore for SstIoCounter {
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

impl ObjStore for SstIoCounter {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if key.as_str().contains("/sst/") {
      self.sst_get_cnt.set(self.sst_get_cnt.get() + 1);
    }
    let out = self.inner.get(key).await?;
    if key.as_str().contains("/sst/") {
      self
        .sst_read_bytes
        .set(self.sst_read_bytes.get() + out.data.len() as u64);
    }
    Ok(out)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    if key.as_str().contains("/sst/") {
      self.sst_range_cnt.set(self.sst_range_cnt.get() + 1);
    }
    let out = self.inner.range_read(key, range).await?;
    if key.as_str().contains("/sst/") {
      self
        .sst_read_bytes
        .set(self.sst_read_bytes.get() + out.len() as u64);
    }
    Ok(out)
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

fn test_fail<T>(msg: impl Display) -> Result<T, String> {
  Err(msg.to_string())
}

fn full_meta(id: u64, level: u8, min: Vec<u8>, max: Vec<u8>, size: u64, cnt: u64) -> SstMeta {
  SstMeta::new(id, level, min, max, size, cnt, FilterKeyDomain::FullKey)
}

fn usage_key(scope: &str, job_id: JobId) -> Result<ObjKey, String> {
  bottommost_usage_key(scope, job_id).ctx("usage key")
}

#[test]
fn m07_r2l7_05_worker_bottommost_persists_exact_usage_without_extra_sst_io() {
  let res: Result<(), String> = (|| {
    let rt = Runtime::new().ctx("runtime")?;
    let obj = SstIoCounter::default();
    rt.block_on(Box::pin(async {
      let scope = "shard/77";
      let mut live_map = BTreeMap::new();
      let mut input_ids = Vec::new();
      let spaces = [(1_u8, 10_u64, 100_u64), (2_u8, 20_u64, 200_u64)];
      let ks = KeyspaceId::new(55).ctx("bad keyspace id")?;
      // Overlapping L0 SSTs with OrdSpace and `b'x' || u24_be` KeyspacePrefix keys.
      for way in 1_u64..=3 {
        let sst = build_space_sst(way, &spaces, Some(ks), 140, 180, &mut live_map)?;
        let key = sst_obj_key(scope, sst.id).ctx("sst key")?;
        obj
          .put(&key, &sst.bytes, PutCond::if_absent())
          .await
          .ctx("put sst")?;
        input_ids.push(sst.id);
      }
      let expected = expected_usage(&live_map)?;

      let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
      let input_level_li: Vec<(u8, SstId)> = input_ids.iter().map(|&id| (0, id)).collect();
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1,
        min_l0_ulid_ms: 50,
      };

      // 1. Non-bottommost job (`target_level = 1 < 6`) must NOT emit `.ausg` usage report.
      let non_bot = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(77),
          input_sst_li: input_ids.clone(),
          target_level: 1,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: false,
          input_level_li: input_level_li.clone(),
          now_ms: 100,
        })
        .await
        .ctx("plan non_bot")?;
      let mut w1 = CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: "w-non-bot".into(),
          bottommost_level: 6,
          next_output_sst_id: 100,
        },
      );
      obj.reset();
      let WorkerOutcome::Compacted { .. } = w1.run_once(110).await.ctx("run non_bot")? else {
        return test_fail("expected non_bot Compacted");
      };
      let base_gets = obj.sst_get_cnt.get();
      let base_ranges = obj.sst_range_cnt.get();
      let base_read_bytes = obj.sst_read_bytes.get();
      let non_bot_usage_key = usage_key(scope, non_bot.id)?;
      match obj.head(&non_bot_usage_key).await {
        Err(ObjErr::NotFound) => {}
        other => return test_fail(format!("non-bottommost must not emit usage: {other:?}")),
      }

      // 2. Bottommost job (`target_level = 6`, `can_drop_tombstones = true`) emits exact `.ausg`
      //    with ZERO extra SST reads.
      let bot = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(77),
          input_sst_li: input_ids,
          target_level: 6,
          fence,
          tier_spec: None,
          key_range: CompactionRange::full(),
          max_output_bytes: 0,
          can_drop_tombstones: true,
          input_level_li,
          now_ms: 200,
        })
        .await
        .ctx("plan bot")?;
      let mut w2 = CompactionWorker::new(
        store,
        WorkerCfg {
          worker_id: "w-bot".into(),
          bottommost_level: 6,
          next_output_sst_id: 200,
        },
      );
      obj.reset();
      let WorkerOutcome::Compacted { .. } = w2.run_once(210).await.ctx("run bot")? else {
        return test_fail("expected bot Compacted");
      };
      if obj.sst_get_cnt.get() != base_gets
        || obj.sst_range_cnt.get() != base_ranges
        || obj.sst_read_bytes.get() != base_read_bytes
      {
        return test_fail("bottommost usage accounting issued extra SST reads");
      }

      verify_usage_report(&obj, scope, bot.id, &expected).await?;
      Ok(())
    }))
  })();
  assert_eq!(res, Ok(()));
}

fn manifest_fence(manifest_ver: u64, min_l0_ulid_ms: u64) -> CompactionManifestFence {
  CompactionManifestFence {
    compactor_epoch: Epoch(1),
    manifest_ver,
    min_l0_ulid_ms,
  }
}

fn worker_cfg(worker_id: &str, next_output_sst_id: u64) -> WorkerCfg {
  WorkerCfg {
    worker_id: worker_id.into(),
    bottommost_level: 6,
    next_output_sst_id,
  }
}

fn bottommost_opts(
  shard: u64,
  input_sst_li: Vec<SstId>,
  max_output_bytes: u64,
  fence: CompactionManifestFence,
  now_ms: u64,
) -> PlanJobOpts {
  let input_level_li = input_sst_li.iter().map(|&id| (0, id)).collect();
  PlanJobOpts {
    shard: ShardId::new(shard),
    input_sst_li,
    target_level: 6,
    fence,
    tier_spec: None,
    key_range: CompactionRange::full(),
    max_output_bytes,
    can_drop_tombstones: true,
    input_level_li,
    now_ms,
  }
}

struct BuiltSst {
  id: SstId,
  bytes: Vec<u8>,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
  entry_cnt: u64,
}

/// Deterministic per-entry seed: identical `(way, space, entry)` always yields the same stream.
fn entry_seed(way: u64, sk: u8, org: u64, sid: u64, i: u32) -> u64 {
  let h = way ^ (u64::from(sk) << 56) ^ (u64::from(i) << 32);
  let h = (h ^ org.wrapping_mul(0x9e37_79b9_7f4a_7c15)).rotate_left(23);
  (h ^ sid.wrapping_mul(0xbf58_476d_1ce4_e5b9)).rotate_left(41)
}

/// Deterministic `SplitMix64` byte stream: incompressible enough that default `SstBuilder`
/// block compression cannot shrink the SST below its raw KV size.
fn pseudo_random_val(mut state: u64, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len + 8);
  while out.len() < len {
    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    out.extend_from_slice(&z.to_le_bytes());
  }
  out.truncate(len);
  out
}

fn build_space_sst(
  way: u64,
  spaces: &[(u8, u64, u64)],
  ks: Option<KeyspaceId>,
  row_cnt: u32,
  val_len: usize,
  live: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<BuiltSst, String> {
  let mut rows: Vec<(Vec<u8>, EntryKind, Vec<u8>)> = Vec::new();
  for &(sk, org, sid) in spaces {
    for i in 0..row_cnt {
      let kind = if i.is_multiple_of(8) {
        SpaceEntryKind::Meta
      } else {
        SpaceEntryKind::Data
      };
      let key = encode_ord_space_key(sk, org, sid, kind, format!("r:{i:04}").as_bytes());
      let del = (i + way as u32).is_multiple_of(5);
      let val = pseudo_random_val(entry_seed(way, sk, org, sid, i), val_len);
      live.insert(key.clone(), (!del).then_some(val.clone()));
      let ek = if del {
        EntryKind::Delete
      } else {
        EntryKind::Put
      };
      let val = if del { Vec::new() } else { val };
      rows.push((key, ek, val));
    }
  }
  if let Some(ks) = ks {
    for j in 0_u32..24 {
      let mut key = ks.prefix_bytes().to_vec();
      key.extend_from_slice(format!("k:{j:03}").as_bytes());
      let del = (j + way as u32).is_multiple_of(6);
      let val = pseudo_random_val(entry_seed(way, b'x', 0, u64::from(j), 0), val_len / 2 + 1);
      live.insert(key.clone(), (!del).then_some(val.clone()));
      let ek = if del {
        EntryKind::Delete
      } else {
        EntryKind::Put
      };
      let val = if del { Vec::new() } else { val };
      rows.push((key, ek, val));
    }
  }
  rows.sort_by(|a, b| a.0.cmp(&b.0));
  let min_key = rows.first().ok_or("empty sst")?.0.clone();
  let max_key = rows.last().ok_or("empty sst")?.0.clone();
  let entry_cnt = rows.len() as u64;
  let mut builder = SstBuilder::new(4096).with_level(0).ctx("builder")?;
  for (k, ek, v) in rows {
    builder.push(&k, ek, &v).ctx("push")?;
  }
  let built = builder.finish().ctx("finish")?;
  Ok(BuiltSst {
    id: SstId(way),
    bytes: built.bytes,
    min_key,
    max_key,
    entry_cnt,
  })
}

fn expected_usage(
  live: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<BTreeMap<SpaceKey, SpaceUsageDelta>, String> {
  let mut expected: BTreeMap<SpaceKey, SpaceUsageDelta> = BTreeMap::new();
  for (k, opt_v) in live {
    let Some(v) = opt_v else {
      continue;
    };
    let (sk, kind) = if k.first() == Some(&b'x') {
      let raw: [u8; 4] = k
        .get(..4)
        .and_then(|s| s.try_into().ok())
        .ok_or("short keyspace key")?;
      let [_, b1, b2, b3] = raw;
      (
        SpaceKey {
          space_kind: b'x',
          org_id: 0,
          space_id: u64::from(u32::from_be_bytes([0, b1, b2, b3])),
        },
        SpaceEntryKind::Data,
      )
    } else {
      decode_ord_space_key(k).ok_or("unclassified live key")?
    };
    let entry = expected.entry(sk).or_insert(SpaceUsageDelta {
      space: sk,
      data_byte: 0,
      meta_byte: 0,
      obj_cnt: 0,
    });
    let sz = (k.len() + v.len()) as u64;
    match kind {
      SpaceEntryKind::Data => {
        entry.data_byte += sz;
        entry.obj_cnt += 1;
      }
      SpaceEntryKind::Meta => entry.meta_byte += sz,
    }
  }
  Ok(expected)
}

async fn verify_usage_report<O: ObjStore>(
  obj: &O,
  scope: &str,
  job_id: JobId,
  expected: &BTreeMap<SpaceKey, SpaceUsageDelta>,
) -> Result<(), String> {
  let key = usage_key(scope, job_id)?;
  let raw = obj.get(&key).await.ctx("get usage")?;
  let (rep_job_id, deltas) =
    decode_bottommost_usage_report(&raw.data).ctx("decode usage report")?;
  if rep_job_id != job_id {
    return test_fail("usage report job_id mismatch");
  }
  let mut actual = BTreeMap::new();
  for d in deltas {
    if actual.insert(d.space, d).is_some() {
      return test_fail("duplicate SpaceKey in usage report");
    }
  }
  if &actual != expected {
    return test_fail(format!(
      "usage reconciliation mismatch: got {actual:?}, expected {expected:?}"
    ));
  }
  Ok(())
}

#[test]
fn m07_r2l7_05_multipart_bottommost_emits_combined_ausg_while_resumed_skips_partial() {
  let res: Result<(), String> = (|| {
    let rt = Runtime::new().ctx("runtime")?;
    let obj = MemObjStore::new();
    rt.block_on(Box::pin(async {
      let scope = "shard/78";
      let spaces = [(1_u8, 10_u64, 100_u64), (2_u8, 20_u64, 200_u64)];
      let mut live_map = BTreeMap::new();
      for way in 1_u64..=2 {
        let sst = build_space_sst(way, &spaces, None, 160, 220, &mut live_map)?;
        if sst.bytes.len() <= 16 * 1024 {
          return test_fail("input SST must exceed 16 KiB raw KV");
        }
        let key = sst_obj_key(scope, sst.id).ctx("sst key")?;
        obj
          .put(&key, &sst.bytes, PutCond::if_absent())
          .await
          .ctx("put sst")?;
      }
      let expected = expected_usage(&live_map)?;
      let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 50);
      let input_ids = vec![SstId(1), SstId(2)];
      let bot = store
        .plan_job_with_meta(bottommost_opts(
          78,
          input_ids.clone(),
          8 * 1024,
          manifest_fence(1, 50),
          300,
        ))
        .await
        .ctx("plan bot")?;
      let mut w1 = CompactionWorker::new(store.clone(), worker_cfg("w-multi", 100));
      let WorkerOutcome::Compacted { .. } = w1.run_once(305).await.ctx("run bot")? else {
        return test_fail("expected multi-part Compacted");
      };
      let st = store.load_state().await.ctx("load state")?;
      let done = st
        .job_li
        .iter()
        .find(|j| j.id == bot.id)
        .ok_or("missing multi-part job")?;
      if done.output_sst_li.len() < 2 {
        return test_fail("expected multiple output SST parts");
      }
      verify_usage_report(&obj, scope, bot.id, &expected).await?;

      let resumed = store
        .plan_job_with_meta(bottommost_opts(
          78,
          input_ids,
          0,
          manifest_fence(2, 60),
          308,
        ))
        .await
        .ctx("plan resumed")?;
      let claimed = store
        .claim_job("w-resume", 310)
        .await
        .ctx("claim resumed")?
        .ok_or("missing claimed job")?;
      if claimed.id != resumed.id {
        return test_fail("claimed an unexpected job");
      }
      let mid_key = encode_ord_space_key(1, 10, 100, SpaceEntryKind::Data, b"r:0060");
      store
        .checkpoint_subcompaction(
          claimed.id,
          "w-resume",
          claimed.epoch,
          CompactProgress {
            job_id: claimed.id,
            processed_byte: 0,
            total_byte: 0,
            output_sst_li: Vec::new(),
            updated_ms: 315,
          },
          SubcompactionCheckpoint {
            resume_after_key: Some(mid_key),
            flushed_output_sst_li: Vec::new(),
            processed_entry_cnt: 0,
            flushed_byte: 0,
          },
        )
        .await
        .ctx("checkpoint")?;
      store.release_worker_jobs("w-resume").await.ctx("release")?;
      let mut w2 = CompactionWorker::new(store.clone(), worker_cfg("w-resumed-run", 400));
      let WorkerOutcome::Compacted { .. } = w2.run_once(320).await.ctx("run resumed")? else {
        return test_fail("expected resumed Compacted");
      };
      let resumed_usage_key = usage_key(scope, resumed.id)?;
      match obj.head(&resumed_usage_key).await {
        Err(ObjErr::NotFound) => Ok(()),
        other => test_fail(format!(
          "resumed partial job must not emit usage: {other:?}"
        )),
      }
    }))
  })();
  assert_eq!(res, Ok(()));
}

#[test]
fn m07_r2l7_05_run_worker_and_gc_loop_emits_ausg_and_sweeps_retired_sst() {
  let res: Result<(), String> = (|| {
    let rt = Runtime::new().ctx("runtime")?;
    let obj = MemObjStore::new();
    rt.block_on(Box::pin(async {
      let scope = "91";
      let shard = ShardId::new(91);
      let ks = KeyspaceId::new(55).ctx("bad keyspace id")?;
      let spaces = [(1_u8, 10_u64, 100_u64), (2_u8, 20_u64, 200_u64)];
      let mut live_map = BTreeMap::new();
      let mut meta_li = Vec::new();
      for way in 1_u64..=2 {
        let sst = build_space_sst(way, &spaces, Some(ks), 40, 64, &mut live_map)?;
        let key = sst_obj_key(scope, sst.id).ctx("sst key")?;
        obj
          .put(&key, &sst.bytes, PutCond::if_absent())
          .await
          .ctx("put sst")?;
        let sz = sst.bytes.len() as u64;
        let meta = full_meta(sst.id.0, 0, sst.min_key, sst.max_key, sz, sst.entry_cnt);
        meta_li.push(meta);
      }
      let expected = expected_usage(&live_map)?;
      let min_key = live_map.keys().next().cloned().ok_or("no live keys")?;
      let max_key = live_map.keys().next_back().cloned().ok_or("no live keys")?;
      let manifest = Manifest {
        shard_id: 91,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 10,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: meta_li,
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      };
      let manifest_key = ObjKey::parse(&shard_manifest_key(91)).ctx("manifest key")?;
      let manifest_bytes = encode_manifest(&manifest).ctx("encode manifest")?;
      obj
        .put(&manifest_key, &manifest_bytes, PutCond::overwrite())
        .await
        .ctx("put manifest")?;

      let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 0);
      let job = store
        .plan_job_with_meta(bottommost_opts(
          91,
          vec![SstId(1), SstId(2)],
          0,
          manifest_fence(1, 0),
          100,
        ))
        .await
        .ctx("plan job")?;
      let stop = Rc::new(LocalNotify::new());
      let stop_wait = Rc::clone(&stop);
      let obj_w = obj.clone();
      let worker_handle = spawn_local(async move {
        let loop_cfg = LoopCfg {
          worker_id: Box::from("r2l7-05-usage-gc"),
          poll_ms: 10,
          heartbeat_ms: 20,
          lease_timeout_ms: 200,
          shutdown_grace_ms: 200,
          max_job_cnt: 1,
          bottommost_level: 6,
          staging_dir: None,
        };
        let gc_cfg = GcLoopCfg {
          grace_ms: 20,
          sweep_interval_ms: 10,
          max_entries: 65_536,
          scope_quota: 4_096,
        };
        run_worker_and_gc_loop(
          obj_w,
          &loop_cfg,
          gc_cfg,
          async move { stop_wait.notified().await },
          |_ev| {},
        )
        .await
      });

      let mut compacted = None;
      for _ in 0..300 {
        let st = store.load_state().await.ctx("load state")?;
        if let Some(j) = st
          .job_li
          .iter()
          .find(|j| j.id == job.id && j.state == CompactionJobState::Compacted)
        {
          compacted = Some(j.clone());
          break;
        }
        sleep(Duration::from_millis(10)).await;
      }
      let compacted = compacted.ok_or("job never reached Compacted")?;
      verify_usage_report(&obj, scope, job.id, &expected).await?;
      let out_id = *compacted
        .output_sst_li
        .first()
        .ok_or("missing output sst")?;
      let next_manifest = Manifest {
        edit_seq: 2,
        next_sst_id: 10,
        sst_li: vec![full_meta(out_id.0, 6, min_key, max_key, 0, 0)],
        ..manifest
      };
      let next_bytes = encode_manifest(&next_manifest).ctx("encode manifest")?;
      obj
        .put(&manifest_key, &next_bytes, PutCond::overwrite())
        .await
        .ctx("put manifest v2")?;
      store
        .commit_job(
          PublishedManifestProof {
            shard,
            job_id: job.id,
            job_epoch: compacted.epoch,
            base_manifest_ver: 1,
            published_manifest_ver: 2,
            output_sst_li: vec![out_id],
          },
          500,
        )
        .await
        .ctx("commit job")?;
      store
        .update_gc_watermark(GcWatermark {
          min_wal_seq: 0,
          min_manifest_ver: 2,
        })
        .await
        .ctx("watermark")?;

      let in_one = sst_obj_key(scope, SstId(1)).ctx("sst key")?;
      let in_two = sst_obj_key(scope, SstId(2)).ctx("sst key")?;
      let out_key = sst_obj_key(scope, out_id).ctx("sst key")?;
      let mut swept = false;
      for _ in 0..300 {
        let gone_one = matches!(obj.head(&in_one).await, Err(ObjErr::NotFound));
        let gone_two = matches!(obj.head(&in_two).await, Err(ObjErr::NotFound));
        if gone_one && gone_two {
          swept = true;
          break;
        }
        sleep(Duration::from_millis(10)).await;
      }
      if !swept {
        return test_fail("retired input SSTs were not swept");
      }
      if obj.head(&out_key).await.is_err() {
        return test_fail("live output SST must be kept");
      }
      stop.notify_one();
      let joined = timeout(Duration::from_secs(2), worker_handle)
        .await
        .map_err(|_| String::from("worker loop stop timeout"))?;
      joined.ctx("join worker")?.ctx("worker loop")?;
      Ok(())
    }))
  })();
  assert_eq!(res, Ok(()));
}

/// Re-seals the trailing CRC32C after a deliberate header mutation.
fn reseal_crc(raw: &mut [u8]) {
  if let Some(body_end) = raw.len().checked_sub(4) {
    let sum = crc32c(&raw[..body_end]);
    raw[body_end..].copy_from_slice(&sum.to_le_bytes());
  }
}

#[test]
fn m07_r2l7_05_decode_usage_report_rejects_malformed_payloads() {
  let res: Result<(), String> = (|| {
    let job_id = JobId::new(77).ok_or("job id")?;
    let delta_li = vec![SpaceUsageDelta {
      space: SpaceKey {
        space_kind: 1,
        org_id: 10,
        space_id: 100,
      },
      data_byte: 4_096,
      meta_byte: 512,
      obj_cnt: 7,
    }];
    let raw = encode_bottommost_usage_report(job_id, &delta_li);
    if raw.get(..4) != Some(&USAGE_REPORT_MAGIC[..]) {
      return test_fail("report magic mismatch");
    }
    let (decoded_job, decoded_li) =
      decode_bottommost_usage_report(&raw).ctx("decode usage report")?;
    if decoded_job != job_id || decoded_li != delta_li {
      return test_fail("usage report round trip mismatch");
    }

    let tail = raw.len() - 1;
    let mut bad_magic = raw.clone();
    bad_magic[0] = b'X';
    let mut bad_ver = raw.clone();
    bad_ver[4..6].copy_from_slice(&(USAGE_REPORT_VER + 1).to_le_bytes());
    reseal_crc(&mut bad_ver);
    let mut bad_flags = raw.clone();
    bad_flags[6..8].copy_from_slice(&1_u16.to_le_bytes());
    reseal_crc(&mut bad_flags);
    let mut zero_job = raw.clone();
    zero_job[8..16].copy_from_slice(&0_u64.to_le_bytes());
    reseal_crc(&mut zero_job);
    let mut bad_crc = raw.clone();
    bad_crc[tail] ^= 0xff;
    let mut bad_cnt = raw.clone();
    bad_cnt[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
    let cases = vec![
      ("truncated", raw[..tail].to_vec()),
      ("empty payload", Vec::new()),
      ("bad magic", bad_magic),
      ("bad version", bad_ver),
      ("bad flags", bad_flags),
      ("zero job id", zero_job),
      ("corrupted crc32c", bad_crc),
      ("overflowing entry count", bad_cnt),
    ];
    for (name, payload) in cases {
      if !matches!(
        decode_bottommost_usage_report(&payload),
        Err(CompactErr::CorruptFormat)
      ) {
        return test_fail(format!("{name} must be rejected"));
      }
    }
    Ok(())
  })();
  assert_eq!(res, Ok(()));
}
