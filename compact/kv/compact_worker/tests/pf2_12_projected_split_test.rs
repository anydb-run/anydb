//! PF2_12 T4: scheduler defaults, `ObjStore::max_stream_obj_bytes` clamping, and O(1)
//! `projected_sst_bytes` pre-splitting on incompressible KV data with `UserKeyPrefix` atomicity.

#[path = "support/sst_decode.rs"]
mod sst_decode;

use core::{cell::Cell, error::Error, future::Future};
use std::{
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_kv_compact_sched::{
  CompactionScheduler, LevelSnapshot, SchedPolicy, SstMeta, SubcompactCfg,
};
use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, PlanJobOpts};
use anydb_kv_compact_worker::{CompactionWorker, WorkerCfg, WorkerOutcome, sst_obj_key};
use anydb_kv_format::{
  CodecKind, EntryKind, FilterKeyDomain, FilterPolicy, MIN_BLOCK_SIZE, SstBuilder,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{
  CompactErr, CompactScheduler, CompactionJobState, CompactionManifestFence, SstId,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{Epoch, ShardId, TSO_LOGICAL_BIT, tso_to_hlc_u64};
use hio::Runtime;
use sst_decode::decode_sst;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const MVCC_TRAILER_LEN: usize = 13;

struct SplitMix64 {
  state: u64,
}

impl SplitMix64 {
  fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let mut z = self.state;
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
  }

  fn fill_bytes(&mut self, len: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
      let chunk = self.next_u64().to_le_bytes();
      let take = (len - out.len()).min(8);
      out.extend_from_slice(&chunk[..take]);
    }
    out
  }
}

#[derive(Clone)]
struct CappedStreamObj {
  inner: MemObjStore,
  cap: u64,
  sst_put_cnt: Rc<Cell<usize>>,
  fail_on_put: Rc<Cell<Option<usize>>>,
  max_put_bytes: Rc<Cell<u64>>,
}

impl CappedStreamObj {
  fn new(cap: u64) -> Self {
    Self {
      inner: MemObjStore::new(),
      cap,
      sst_put_cnt: Rc::new(Cell::new(0)),
      fail_on_put: Rc::new(Cell::new(None)),
      max_put_bytes: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for CappedStreamObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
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

  fn max_stream_obj_bytes(&self) -> Option<u64> {
    Some(self.cap)
  }
}

impl ObjStreamStore for CappedStreamObj {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, mut next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    if init.key.as_str().contains("/sst/") {
      let next_cnt = self.sst_put_cnt.get() + 1;
      self.sst_put_cnt.set(next_cnt);
      if self.fail_on_put.get() == Some(next_cnt) {
        self.fail_on_put.set(None);
        return Err(ObjErr::Backend("injected stream failure".into()));
      }
      let streamed = Rc::new(Cell::new(0_u64));
      let streamed_ref = Rc::clone(&streamed);
      let cap = self.cap;
      let meta = self
        .inner
        .put_stream(init, move || {
          let fut = next_chunk();
          let streamed_ref = Rc::clone(&streamed_ref);
          async move {
            let chunk = fut.await?;
            if let Some(ref data) = chunk {
              let next_total = streamed_ref.get().saturating_add(data.len() as u64);
              if next_total > cap {
                return Err(ObjErr::PayloadTooLarge {
                  limit: usize::try_from(cap).unwrap_or(usize::MAX),
                  actual: usize::try_from(next_total).unwrap_or(usize::MAX),
                });
              }
              streamed_ref.set(next_total);
            }
            Ok(chunk)
          }
        })
        .await?;
      if meta.size_byte > self.max_put_bytes.get() {
        self.max_put_bytes.set(meta.size_byte);
      }
      return Ok(meta);
    }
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

fn ts_ms(ms: u64) -> u64 {
  ms << TSO_LOGICAL_BIT
}

fn mvcc_key(user: &[u8], ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(user.len() + MVCC_TRAILER_LEN);
  out.extend_from_slice(user);
  let hlc = tso_to_hlc_u64(ts_ms(ms));
  out.extend_from_slice(&(!hlc.physical_ms).to_be_bytes());
  out.extend_from_slice(&(!hlc.logical).to_be_bytes());
  out.push(0x01);
  out
}

fn user_of(key: &[u8]) -> Result<&[u8], &'static str> {
  key
    .len()
    .checked_sub(MVCC_TRAILER_LEN)
    .map(|split| &key[..split])
    .ok_or("mvcc key shorter than trailer")
}

fn mk_sst_meta(
  id: SstId,
  level: u8,
  bytes_len: u64,
  entry_cnt: u64,
  min_key: Vec<u8>,
  max_key: Vec<u8>,
) -> SstMeta {
  SstMeta {
    id,
    level,
    size_byte: bytes_len,
    entry_cnt,
    tombstone_cnt: 0,
    min_key,
    max_key,
  }
}

#[test]
fn pf2_12_sched_defaults_and_stream_cap_clamping() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let default_sub = SubcompactCfg::default();
    assert!(default_sub.max_output_sst_bytes > 0);

    let uncapped_store = CompactionsStore::new(MemObjStore::new(), "pf2-12-uncapped");
    let uncapped_sched = CompactionScheduler::new(
      uncapped_store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 2,
        ..SchedPolicy::default()
      },
      FilterKeyDomain::FullKey,
    );
    assert_eq!(
      uncapped_sched.max_output_bytes(),
      default_sub.max_output_sst_bytes
    );

    let snap = LevelSnapshot {
      sst_li: vec![
        mk_sst_meta(SstId(1), 0, 10_000, 10, b"a".to_vec(), b"m".to_vec()),
        mk_sst_meta(SstId(2), 0, 10_000, 10, b"n".to_vec(), b"z".to_vec()),
      ],
    };
    let uncapped_job = uncapped_sched
      .maybe_schedule(&snap, 100)
      .await?
      .ok_or("expected uncapped scheduled job")?;
    let uncapped_ext = uncapped_store
      .load_job_ext(uncapped_job.id)
      .await?
      .ok_or("missing uncapped ext")?;
    assert_eq!(
      uncapped_ext.max_output_bytes,
      default_sub.max_output_sst_bytes
    );

    let cap = 64 * 1024_u64;
    let capped_obj = CappedStreamObj::new(cap);
    let capped_store = CompactionsStore::new(capped_obj, "pf2-12-capped").with_manifest_fence(1, 1);
    let capped_sched = CompactionScheduler::new(
      capped_store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 2,
        ..SchedPolicy::default()
      },
      FilterKeyDomain::FullKey,
    );
    assert_eq!(capped_sched.max_output_bytes(), cap);

    let job_default = capped_sched
      .maybe_schedule(&snap, 200)
      .await?
      .ok_or("expected capped scheduled job")?;
    let ext_default = capped_store
      .load_job_ext(job_default.id)
      .await?
      .ok_or("missing capped ext")?;
    assert_eq!(ext_default.max_output_bytes, cap);

    // Caller override below cap is preserved; override above cap is clamped.
    let sub_sched = capped_sched.with_max_output_bytes(16 * 1024);
    assert_eq!(sub_sched.max_output_bytes(), 16 * 1024);
    let over_sched = sub_sched.with_max_output_bytes(cap * 8);
    assert_eq!(over_sched.max_output_bytes(), cap);

    // Use distinct SST IDs from `job_default` so in-flight exclusion does not skip scheduling.
    let sub_sst_li = [
      mk_sst_meta(SstId(3), 0, 10_000, 10, b"a".to_vec(), b"m".to_vec()),
      mk_sst_meta(SstId(4), 0, 10_000, 10, b"n".to_vec(), b"z".to_vec()),
    ];
    let (_, sub_jobs) = over_sched
      .schedule_subcompactions(
        &sub_sst_li,
        SubcompactCfg {
          target_subjob_cnt: 2,
          min_subcompaction_bytes: 1_024,
          max_output_sst_bytes: 0,
        },
        None,
        300,
      )
      .await?
      .ok_or("expected subcompaction jobs")?;
    for sj in &sub_jobs {
      let ext = capped_store
        .load_job_ext(sj.id)
        .await?
        .ok_or("missing subjob ext")?;
      assert_eq!(ext.max_output_bytes, cap);
    }

    // Zero stream cap keeps `spec.max_output_bytes == 0` instead of falling back to 8 MiB.
    let zero_store =
      CompactionsStore::new(CappedStreamObj::new(0), "pf2-12-cap-zero").with_manifest_fence(1, 1);
    let zero_sched = CompactionScheduler::new(
      zero_store.clone(),
      SchedPolicy {
        l0_trigger_cnt: 2,
        ..SchedPolicy::default()
      },
      FilterKeyDomain::FullKey,
    );
    assert_eq!(zero_sched.max_output_bytes(), 0);
    let (_, zero_subs) = zero_sched
      .schedule_subcompactions(
        &snap.sst_li,
        SubcompactCfg {
          target_subjob_cnt: 2,
          min_subcompaction_bytes: 1_024,
          max_output_sst_bytes: 0,
        },
        None,
        400,
      )
      .await?
      .ok_or("expected zero-cap subjobs")?;
    for sj in &zero_subs {
      let ext = zero_store
        .load_job_ext(sj.id)
        .await?
        .ok_or("missing zero-cap subjob ext")?;
      assert_eq!(ext.max_output_bytes, 0);
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn pf2_12_incompressible_full_key_pre_splits_under_stream_cap() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cap = 32 * 1024_u64;
    let obj = CappedStreamObj::new(cap);
    let scope = "pf2-12-full";
    let mut rng = SplitMix64::new(0x5046_3231_3204);
    let mut oracle: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    let mut input_ids = Vec::new();
    let mut input_levels = Vec::new();

    // Build 5 overlapping L0 SSTs with incompressible random values (~150 KiB merged).
    for way in 1..=5_u64 {
      let mut builder = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
      for i in 0..80_u32 {
        let mut key = format!("fk:{i:04}:").into_bytes();
        key.extend_from_slice(&((i.wrapping_mul(2654435761)) & 0xffff).to_be_bytes());
        let (kind, val) = if (i + way as u32).is_multiple_of(11) {
          oracle.insert(key.clone(), None);
          (EntryKind::Delete, Vec::new())
        } else {
          let v = rng.fill_bytes(1_400 + ((i as usize * 37) % 500));
          oracle.insert(key.clone(), Some(v.clone()));
          (EntryKind::Put, v)
        };
        builder.push(&key, kind, &val)?;
      }
      let built = builder.finish()?;
      let id = SstId(way);
      obj
        .put(&sst_obj_key(scope, id)?, &built.bytes, PutCond::if_absent())
        .await?;
      input_ids.push(id);
      input_levels.push((0, id));
    }

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 10);
    let expected: Vec<(Vec<u8>, Option<Vec<u8>>)> = oracle.into_iter().collect();

    // Run both `max_output_bytes: 0` and `max_output_bytes: cap * 4`; worker must clamp to `cap`.
    for (round, req_limit) in [0_u64, cap * 4].into_iter().enumerate() {
      obj.max_put_bytes.set(0);
      let fence = CompactionManifestFence {
        compactor_epoch: Epoch(1),
        manifest_ver: 1 + round as u64,
        min_l0_ulid_ms: 10,
      };
      let job = store
        .plan_job_with_meta(PlanJobOpts {
          shard: ShardId::new(1),
          input_sst_li: input_ids.clone(),
          target_level: 2,
          fence,
          tier_spec: Some(JobTierSpec {
            block_size_byte: MIN_BLOCK_SIZE as u32,
            compression: CodecKind::Lz4Fast,
            filter: FilterPolicy::Bf8 {
              fallback_bits_per_key: 10,
            },
            range_digest_max_len: 8,
            small_sst_omit_filter: false,
            key_domain: FilterKeyDomain::FullKey,
          }),
          key_range: CompactionRange::full(),
          max_output_bytes: req_limit,
          can_drop_tombstones: false,
          input_level_li: input_levels.clone(),
          now_ms: 100 + round as u64,
        })
        .await?;

      let mut worker = CompactionWorker::new(
        store.clone(),
        WorkerCfg {
          worker_id: format!("w-full-{round}").into(),
          bottommost_level: 6,
          next_output_sst_id: 100 + round as u64 * 100,
        },
      );
      let WorkerOutcome::Compacted {
        job_id, entry_cnt, ..
      } = worker.run_once(200 + round as u64).await?
      else {
        return Err("expected compacted outcome".into());
      };
      assert_eq!(job_id, job.id);
      assert_eq!(entry_cnt, expected.len());
      assert!(obj.max_put_bytes.get() <= cap);

      let st = store.load_state().await?;
      let done = st
        .job_li
        .iter()
        .find(|j| j.id == job.id)
        .ok_or("missing completed job")?;
      assert_eq!(done.state, CompactionJobState::Compacted);
      assert!(done.output_sst_li.len() >= 4);

      let mut decoded_all = Vec::with_capacity(expected.len());
      for &out_id in &done.output_sst_li {
        let raw = obj.get(&sst_obj_key(scope, out_id)?).await?.data;
        assert!(
          raw.len() as u64 <= cap,
          "output SST {} exceeded stream cap: {} > {}",
          out_id.0,
          raw.len(),
          cap
        );
        for row in decode_sst(&raw)? {
          decoded_all.push((row.key, row.value));
        }
      }
      assert_eq!(decoded_all, expected);
    }
    Ok::<(), Box<dyn Error>>(())
  }))
}

fn single_plan_opts(
  input_id: SstId,
  input_level: u8,
  target_level: u8,
  max_output_bytes: u64,
  tier_spec: Option<JobTierSpec>,
) -> PlanJobOpts {
  PlanJobOpts {
    shard: ShardId::new(1),
    input_sst_li: vec![input_id],
    target_level,
    fence: CompactionManifestFence {
      compactor_epoch: Epoch(1),
      manifest_ver: 1,
      min_l0_ulid_ms: 10,
    },
    tier_spec,
    key_range: CompactionRange::full(),
    max_output_bytes,
    can_drop_tombstones: false,
    input_level_li: vec![(input_level, input_id)],
    now_ms: 100,
  }
}

#[test]
fn pf2_12_incompressible_mvcc_keeps_user_key_atomic_and_caps_oversized() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cap = 36 * 1024_u64;
    let obj = CappedStreamObj::new(cap);
    let mut rng = SplitMix64::new(0x5046_3231_32AA);

    // Subtest A: soft quota < cap preserves UserKeyPrefix atomicity while staying <= cap.
    let scope_a = "pf2-12-mvcc-atomic";
    let mut rows_a = Vec::new();
    for v_idx in 0..8_u32 {
      let mut val = rng.fill_bytes(1_500);
      val.push(0x01);
      rows_a.push((mvcc_key(b"u_head", 900 - u64::from(v_idx)), val));
    }
    for v_idx in 0..10_u32 {
      let mut val = rng.fill_bytes(1_600);
      val.push(0x01);
      rows_a.push((mvcc_key(b"u_mid", 800 - u64::from(v_idx)), val));
    }
    for v_idx in 0..4_u32 {
      let mut val = rng.fill_bytes(1_500);
      val.push(0x01);
      rows_a.push((mvcc_key(b"u_tail", 700 - u64::from(v_idx)), val));
    }
    rows_a.sort_by(|a, b| FilterKeyDomain::UserKeyPrefix.cmp_keys(&a.0, &b.0));

    let mut b_a = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(1)?
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    for (k, v) in &rows_a {
      b_a.push(k, EntryKind::Put, v)?;
    }
    let built_a = b_a.finish()?;
    obj
      .put(
        &sst_obj_key(scope_a, SstId(1))?,
        &built_a.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store_a = CompactionsStore::new(obj.clone(), scope_a).with_manifest_fence(1, 10);
    let tier_spec = JobTierSpec {
      block_size_byte: MIN_BLOCK_SIZE as u32,
      compression: CodecKind::Lz4Fast,
      filter: FilterPolicy::Bf8 {
        fallback_bits_per_key: 10,
      },
      range_digest_max_len: 8,
      small_sst_omit_filter: false,
      key_domain: FilterKeyDomain::UserKeyPrefix,
    };
    let job_a = store_a
      .plan_job_with_meta(single_plan_opts(SstId(1), 1, 2, 14 * 1024, Some(tier_spec)))
      .await?;
    let mut w_a = CompactionWorker::new(
      store_a.clone(),
      WorkerCfg {
        worker_id: "w-mvcc-a".into(),
        bottommost_level: 6,
        next_output_sst_id: 20,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = w_a.run_once(150).await? else {
      return Err("expected compacted mvcc atomic output".into());
    };
    assert_eq!(entry_cnt, rows_a.len());
    let done_a = store_a
      .load_state()
      .await?
      .job_li
      .into_iter()
      .find(|j| j.id == job_a.id)
      .ok_or("missing job_a")?;
    assert!(done_a.output_sst_li.len() >= 2);
    let mut seen_users = BTreeSet::new();
    let mut prev_user: Option<Vec<u8>> = None;
    let mut out_a = Vec::new();
    for &out_id in &done_a.output_sst_li {
      let raw = obj.get(&sst_obj_key(scope_a, out_id)?).await?.data;
      assert!(raw.len() as u64 <= cap);
      let rows = decode_sst(&raw)?;
      let mut part_users = BTreeSet::new();
      for r in rows {
        let u = user_of(&r.key)?.to_vec();
        part_users.insert(u);
        out_a.push((r.key, r.value.ok_or("unexpected delete")?));
      }
      for u in &part_users {
        if prev_user.as_ref() != Some(u) {
          assert!(seen_users.insert(u.clone()), "user_key split across SSTs");
        }
        prev_user = Some(u.clone());
      }
    }
    assert_eq!(out_a, rows_a);

    // Subtest B: single giant user_key (> 2 * cap) must split strictly <= cap without failing put_stream.
    let scope_b = "pf2-12-mvcc-giant";
    let mut rows_b = Vec::new();
    for v_idx in 0..42_u32 {
      let mut val = rng.fill_bytes(1_900);
      val.push(0x01);
      rows_b.push((mvcc_key(b"u_giant", 2_000 - u64::from(v_idx)), val));
    }
    for v_idx in 0..6_u32 {
      let mut val = rng.fill_bytes(1_500);
      val.push(0x01);
      rows_b.push((mvcc_key(b"u_after", 1_000 - u64::from(v_idx)), val));
    }
    rows_b.sort_by(|a, b| FilterKeyDomain::UserKeyPrefix.cmp_keys(&a.0, &b.0));

    let mut b_b = SstBuilder::new(MIN_BLOCK_SIZE)
      .with_level(1)?
      .with_key_domain(FilterKeyDomain::UserKeyPrefix);
    for (k, v) in &rows_b {
      b_b.push(k, EntryKind::Put, v)?;
    }
    let built_b = b_b.finish()?;
    obj
      .put(
        &sst_obj_key(scope_b, SstId(1))?,
        &built_b.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store_b = CompactionsStore::new(obj.clone(), scope_b).with_manifest_fence(1, 10);
    let job_b = store_b
      .plan_job_with_meta(single_plan_opts(SstId(1), 1, 2, 0, Some(tier_spec)))
      .await?;
    let mut w_b = CompactionWorker::new(
      store_b.clone(),
      WorkerCfg {
        worker_id: "w-mvcc-b".into(),
        bottommost_level: 6,
        next_output_sst_id: 50,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = w_b.run_once(250).await? else {
      return Err("expected compacted giant mvcc output".into());
    };
    assert_eq!(entry_cnt, rows_b.len());
    let done_b = store_b
      .load_state()
      .await?
      .job_li
      .into_iter()
      .find(|j| j.id == job_b.id)
      .ok_or("missing job_b")?;
    assert!(done_b.output_sst_li.len() >= 3);

    let mut out_b = Vec::with_capacity(rows_b.len());
    for &out_id in &done_b.output_sst_li {
      let raw = obj.get(&sst_obj_key(scope_b, out_id)?).await?.data;
      assert!(
        raw.len() as u64 <= cap,
        "giant MVCC SST {} exceeded physical stream cap: {} > {}",
        out_id.0,
        raw.len(),
        cap
      );
      for r in decode_sst(&raw)? {
        out_b.push((r.key, r.value.ok_or("unexpected delete")?));
      }
    }
    assert_eq!(out_b, rows_b);
    Ok::<(), Box<dyn Error>>(())
  }))
}

async fn assert_stream_cap_rejects(cap: u64, scope: &str, sst_bytes: &[u8]) -> TestResult {
  let obj = CappedStreamObj::new(cap);
  obj
    .put(
      &sst_obj_key(scope, SstId(1))?,
      sst_bytes,
      PutCond::if_absent(),
    )
    .await?;
  let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 10);
  store
    .plan_job_with_meta(single_plan_opts(SstId(1), 0, 1, 0, None))
    .await?;
  let mut worker = CompactionWorker::new(
    store,
    WorkerCfg {
      worker_id: format!("w-{scope}").into(),
      bottommost_level: 6,
      next_output_sst_id: 10,
    },
  );
  let err = worker
    .run_once(120)
    .await
    .err()
    .ok_or("stream cap smaller than single entry must reject in prepare_next_part")?;
  assert!(matches!(err, CompactErr::InvalidInput(_)));
  assert_eq!(obj.sst_put_cnt.get(), 0, "must reject before put_stream");
  assert!(matches!(
    obj.head(&sst_obj_key(scope, SstId(10))?).await,
    Err(ObjErr::NotFound)
  ));
  Ok(())
}

#[test]
fn pf2_12_incompressible_capped_crash_resume_and_zero_cap_guard() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let cap = 24 * 1024_u64;
    let obj = CappedStreamObj::new(cap);
    let scope = "pf2-12-resume";
    let mut rng = SplitMix64::new(0x5046_3231_3255);
    let mut rows = Vec::new();
    for i in 0..48_u32 {
      let key = format!("rk:{i:04}").into_bytes();
      let val = rng.fill_bytes(1_500);
      rows.push((key, val));
    }
    let mut b = SstBuilder::new(MIN_BLOCK_SIZE).with_level(0)?;
    for (k, v) in &rows {
      b.push(k, EntryKind::Put, v)?;
    }
    let built = b.finish()?;
    obj
      .put(
        &sst_obj_key(scope, SstId(1))?,
        &built.bytes,
        PutCond::if_absent(),
      )
      .await?;

    let store = CompactionsStore::new(obj.clone(), scope).with_manifest_fence(1, 10);
    let job = store
      .plan_job_with_meta(single_plan_opts(SstId(1), 0, 1, 0, None))
      .await?;

    obj.fail_on_put.set(Some(2));
    let mut w1 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-crash".into(),
        bottommost_level: 6,
        next_output_sst_id: 20,
      },
    );
    let err = w1
      .run_once(110)
      .await
      .err()
      .ok_or("expected part 2 failure")?;
    assert!(matches!(err, CompactErr::Unavailable(_)));
    let ext = store.load_job_ext(job.id).await?.ok_or("missing ext")?;
    let ckpt = ext.checkpoint.ok_or("missing part 1 checkpoint")?;
    assert_eq!(ckpt.flushed_output_sst_li, vec![SstId(20)]);
    assert_eq!(store.reclaim_stale_jobs(2_000, 500).await?, vec![job.id]);

    let mut w2 = CompactionWorker::new(
      store.clone(),
      WorkerCfg {
        worker_id: "w-resume".into(),
        bottommost_level: 6,
        next_output_sst_id: 30,
      },
    );
    let WorkerOutcome::Compacted { entry_cnt, .. } = w2.run_once(2_100).await? else {
      return Err("expected resumed compacted output".into());
    };
    assert_eq!(entry_cnt, rows.len());
    let done = store
      .load_state()
      .await?
      .job_li
      .into_iter()
      .find(|j| j.id == job.id)
      .ok_or("missing done job")?;
    assert!(done.output_sst_li.len() >= 3);
    let mut resumed_rows = Vec::with_capacity(rows.len());
    for &out_id in &done.output_sst_li {
      let raw = obj.get(&sst_obj_key(scope, out_id)?).await?.data;
      assert!(raw.len() as u64 <= cap);
      for r in decode_sst(&raw)? {
        resumed_rows.push((r.key, r.value.ok_or("unexpected delete")?));
      }
    }
    assert_eq!(resumed_rows, rows);

    // Both zero and non-zero `hard_max_bytes` reject an oversized single entry in `prepare_next_part`
    // without issuing `put_stream` or writing any output object.
    assert_stream_cap_rejects(0, "pf2-12-zero", &built.bytes).await?;
    assert_stream_cap_rejects(512, "pf2-12-small-512", &built.bytes).await?;
    Ok::<(), Box<dyn Error>>(())
  }))
}
