//! GV3_18 regressions: bounded GC tracker memory, streaming sweeps, and bounded `gc_pending.acmp`.

#[path = "support/gc_meta.rs"]
mod gc_meta;

use core::error::Error;
use std::{cell::Cell, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{ManifestGcTracker, SafeGc, ScopeGcTracker, sst_obj_key};
use anydb_kv_format::{
  FilterKeyDomain, Manifest, ManifestCheckpoint, SstMeta, VersionEdit, encode_manifest,
  encode_version_edit, manifest_edit_key, shard_manifest_key,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactScheduler, GcWatermark, SstId};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use gc_meta::{ensure_scope_probe, sweep_meta_round};
use hio::Runtime;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const PENDING_MAX_BYTES: usize = 256 * 1024;

#[derive(Clone, Default)]
struct LimitRecordingObj {
  inner: MemObjStore,
  sst_list_calls: Rc<Cell<usize>>,
  max_sst_limit: Rc<Cell<usize>>,
}

impl ObjStore for LimitRecordingObj {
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
    if req.prefix.ends_with("/sst/") {
      let calls = self.sst_list_calls.get().saturating_add(1);
      self.sst_list_calls.set(calls);
      if req.limit > self.max_sst_limit.get() {
        self.max_sst_limit.set(req.limit);
      }
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn sst_meta(id: u64, level: u8) -> SstMeta {
  SstMeta::new(
    id,
    level,
    b"a".to_vec(),
    b"z".to_vec(),
    64,
    1,
    FilterKeyDomain::FullKey,
  )
}

async fn put_manifest<O: ObjStore>(obj: &O, manifest: &Manifest) -> TestResult {
  let key = ObjKey::parse(&shard_manifest_key(manifest.shard_id))?;
  let bytes = encode_manifest(manifest)?;
  obj.put(&key, &bytes, PutCond::overwrite()).await?;
  Ok(())
}

async fn seed_stub<O: ObjStore>(obj: &O, scope: &str, id: u64, data: &[u8]) -> TestResult {
  let key = sst_obj_key(scope, SstId(id))?;
  obj.put(&key, data, PutCond::if_absent()).await?;
  Ok(())
}

async fn key_exists<O: ObjStore>(obj: &O, key: &ObjKey) -> TestResult<bool> {
  match obj.head(key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(Box::new(err)),
  }
}

async fn seed_edit_scope(obj: &MemObjStore, shard_id: u64, edit_cnt: u64) -> TestResult<String> {
  let scope = format!("shard/{shard_id}");
  let mut store = CompactionsStore::new(obj.clone(), scope.as_str());
  store.advance_epoch(Epoch(1)).await?;
  ensure_scope_probe(obj, scope.as_str()).await;
  put_manifest(
    obj,
    &Manifest {
      shard_id,
      epoch: 1,
      edit_seq: edit_cnt,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      sst_li: Vec::new(),
      checkpoints: vec![ManifestCheckpoint {
        id: 1,
        manifest_seq: edit_cnt,
        expire_wall_ms: u64::MAX,
        sst_id_li: Vec::new(),
      }],
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    },
  )
  .await?;
  for seq in 1..=edit_cnt {
    let edit = VersionEdit {
      shard_id,
      edit_seq: seq,
      epoch: 1,
      next_sst_id: 10,
      wal_flushed_seq: 0,
      low_watermark_seq: 0,
      add_sst_li: Vec::new(),
      del_sst_id_li: Vec::new(),
      add_checkpoints: Vec::new(),
      del_checkpoint_id_li: Vec::new(),
      reserved_sst_floor: 0,
      wal_replay_seq: 0,
    };
    let key = ObjKey::parse(&manifest_edit_key(shard_id, seq))?;
    let bytes = encode_version_edit(&edit)?;
    obj.put(&key, &bytes, PutCond::if_absent()).await?;
  }
  Ok(scope)
}

#[test]
fn gv3_18_200k_orphans_bounded_memory_streamed_deletes_and_pending_cap() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = LimitRecordingObj::default();
    let scope = "601";
    let shard_id = 601_u64;
    let live_id = 200_001_u64;
    CompactionsStore::new(obj.clone(), scope)
      .update_gc_watermark(GcWatermark {
        min_wal_seq: 0,
        min_manifest_ver: 1,
      })
      .await?;
    put_manifest(
      &obj,
      &Manifest {
        shard_id,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: live_id + 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(live_id, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;
    let stub = b"orphan";
    for id in 1..=200_000_u64 {
      seed_stub(&obj, scope, id, stub).await?;
    }
    seed_stub(&obj, scope, live_id, b"live").await?;

    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope));
    let pending_key = ObjKey::parse(&format!("compactions/{scope}/gc_pending.acmp"))?;

    let mut tracker = ScopeGcTracker::default();
    assert_eq!(tracker.max_entries(), 65_536);
    assert_eq!(tracker.scope_quota(), 4_096);
    let rep1 = gc
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
      .ok_or("missing round 1 report")?;
    assert!(rep1.deleted_sst_li.is_empty());
    assert!(rep1.saturated_cnt > 0);
    assert_eq!(obj.max_sst_limit.get(), 256);
    assert!(obj.sst_list_calls.get() > 1);
    assert!(tracker.tracked_cnt() <= tracker.max_entries());
    assert!(tracker.scope_tracked_cnt(scope) <= tracker.scope_quota());
    let first_pending = obj.get(&pending_key).await?.data;
    assert!(first_pending.len() <= PENDING_MAX_BYTES);

    let mut large = ScopeGcTracker::new(200_000).with_scope_quota(200_000);
    let large_rep = gc
      .sweep_scope_if_manifest(1_200, 500, &mut large)
      .await?
      .ok_or("missing large report")?;
    assert!(large_rep.deleted_sst_li.is_empty());
    assert!(large.tracked_cnt() <= large.max_entries());
    assert!(large.scope_tracked_cnt(scope) <= large.scope_quota());
    assert!(large.tracked_cnt() > 65_536);
    let capped_pending = obj.get(&pending_key).await?.data;
    assert!(!capped_pending.is_empty());
    assert!(capped_pending.len() <= PENDING_MAX_BYTES);

    let rep2 = gc
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
      .ok_or("missing round 2 report")?;
    let deleted_cnt = rep2.deleted_sst_li.len();
    assert!(deleted_cnt > 0);
    assert!(deleted_cnt <= tracker.scope_quota());
    assert!(deleted_cnt <= tracker.max_entries());
    assert!(tracker.tracked_cnt() <= tracker.max_entries());
    assert!(tracker.scope_tracked_cnt(scope) <= tracker.scope_quota());
    let orphan1 = sst_obj_key(scope, SstId(1))?;
    let orphan_tail = sst_obj_key(scope, SstId(200_000))?;
    let live_key = sst_obj_key(scope, SstId(live_id))?;
    assert!(!key_exists(&obj, &orphan1).await?);
    assert!(key_exists(&obj, &orphan_tail).await?);
    assert!(key_exists(&obj, &live_key).await?);
    Ok(())
  }))
}

#[test]
fn gv3_18_manifest_tracker_enforces_global_and_scope_limits() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope_a = seed_edit_scope(&obj, 602, 8).await?;
    let scope_b = seed_edit_scope(&obj, 603, 4).await?;

    let default_tracker = ManifestGcTracker::default();
    assert_eq!(default_tracker.max_entries(), 65_536);
    assert_eq!(default_tracker.scope_quota(), 4_096);
    let mut tracker = ManifestGcTracker::new(5).with_scope_quota(3);
    let failures = sweep_meta_round(&obj, 1_000, 100, &mut tracker).await?;
    assert!(failures.is_empty());
    assert_eq!(tracker.scope_tracked_cnt(&scope_a), 3);
    assert!(tracker.tracked_cnt() <= 5);
    let failures = sweep_meta_round(&obj, 1_000, 100, &mut tracker).await?;
    assert!(failures.is_empty());
    assert!(tracker.scope_tracked_cnt(&scope_b) <= 3);
    assert!(tracker.tracked_cnt() <= 5);
    assert_eq!(tracker.tracked_cnt(), 5);

    let failures = sweep_meta_round(&obj, 1_100, 100, &mut tracker).await?;
    assert!(failures.is_empty());
    assert!(tracker.scope_tracked_cnt(&scope_a) <= 3);
    assert!(tracker.tracked_cnt() <= 5);
    let edit1 = ObjKey::parse(&manifest_edit_key(602, 1))?;
    let edit2 = ObjKey::parse(&manifest_edit_key(602, 2))?;
    let edit3 = ObjKey::parse(&manifest_edit_key(602, 3))?;
    let edit4 = ObjKey::parse(&manifest_edit_key(602, 4))?;
    assert!(!key_exists(&obj, &edit1).await?);
    assert!(!key_exists(&obj, &edit2).await?);
    assert!(!key_exists(&obj, &edit3).await?);
    assert!(key_exists(&obj, &edit4).await?);
    Ok(())
  }))
}
