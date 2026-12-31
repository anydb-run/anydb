//! SY1_21 regressions: fail-closed `list_page` truncation handling, single-pass
//! non-truncated pagination, per-scope bounded orphan tracking, and saturation signaling.

#[path = "support/sst_encode.rs"]
mod sst_encode;

use core::error::Error;
use std::{cell::RefCell, rc::Rc};

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_compact_worker::{
  SafeGc, ScopeGcTracker, load_live_sst_snapshot_from_obj, sst_obj_key,
  sweep_discovered_scopes_round,
};
use anydb_kv_format::{
  FilterKeyDomain, Manifest, SstMeta, VersionEdit, encode_manifest, encode_version_edit,
};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::{CompactErr, CompactScheduler, GcWatermark, SstId};
use anydb_spi_obj::{
  DeleteCond, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio::Runtime;
use sst_encode::{SstEntry, encode_sst};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type ListReqLog = Rc<RefCell<Vec<(Box<str>, Option<ListCursor>)>>>;

#[derive(Clone, Default)]
struct FaultListObj {
  inner: MemObjStore,
  truncate_missing_cursor_prefix: Rc<RefCell<Option<Box<str>>>>,
  spurious_cursor_when_complete: Rc<RefCell<bool>>,
  list_reqs: ListReqLog,
}

impl ObjStore for FaultListObj {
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
    self
      .list_reqs
      .borrow_mut()
      .push((req.prefix.clone(), req.start_after.clone()));
    if let Some(target_prefix) = self.truncate_missing_cursor_prefix.borrow().as_deref()
      && req.prefix.as_ref() == target_prefix
    {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: true,
      });
    }
    let mut page = self.inner.list_page(req).await?;
    if *self.spurious_cursor_when_complete.borrow() && !page.truncated {
      page.next_cursor = Some(ListCursor::new("spurious/cursor"));
    }
    Ok(page)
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

async fn seed_sst<O: ObjStore>(obj: &O, scope: &str, id: u64) -> TestResult {
  let bytes = encode_sst(&[SstEntry {
    key: b"k".to_vec(),
    seq: id,
    value: Some(b"val".to_vec()),
  }])?;
  obj
    .put(
      &sst_obj_key(scope, SstId(id))?,
      &bytes,
      PutCond::if_absent(),
    )
    .await?;
  Ok(())
}

async fn put_manifest<O: ObjStore>(obj: &O, manifest: &Manifest) -> TestResult {
  let key = ObjKey::parse(&format!("shard/{}/manifest", manifest.shard_id))?;
  let bytes = encode_manifest(manifest)?;
  obj.put(&key, &bytes, PutCond::overwrite()).await?;
  Ok(())
}

async fn put_edit<O: ObjStore>(obj: &O, edit: &VersionEdit) -> TestResult {
  let key = ObjKey::parse(&format!(
    "shard/{}/manifest.edit/{:020}",
    edit.shard_id, edit.edit_seq
  ))?;
  let bytes = encode_version_edit(edit)?;
  obj.put(&key, &bytes, PutCond::overwrite()).await?;
  Ok(())
}

async fn sst_exists<O: ObjStore>(obj: &O, scope: &str, id: u64) -> ObjResult<bool> {
  let key = sst_obj_key(scope, SstId(id)).map_err(|_| ObjErr::InvalidKey)?;
  match obj.head(&key).await {
    Ok(_) => Ok(true),
    Err(ObjErr::NotFound) => Ok(false),
    Err(err) => Err(err),
  }
}

async fn init_watermark<O: ObjStore + Clone>(
  obj: &O,
  scope: &str,
  min_manifest_ver: u64,
) -> TestResult {
  CompactionsStore::new(obj.clone(), scope)
    .update_gc_watermark(GcWatermark {
      min_wal_seq: 0,
      min_manifest_ver,
    })
    .await?;
  Ok(())
}

#[test]
fn sy1_21_truncated_page_without_cursor_fails_closed_with_zero_deletes() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = FaultListObj::default();
    let scope = "11";
    init_watermark(&obj, scope, 10).await?;

    seed_sst(&obj, scope, 1).await?;
    seed_sst(&obj, scope, 10).await?;
    seed_sst(&obj, scope, 20).await?;

    put_manifest(
      &obj,
      &Manifest {
        shard_id: 11,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 30,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(10, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;
    // Tail edit adds active SST 20; if listing truncates silently, SST 20 looks like an orphan.
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 11,
        edit_seq: 2,
        epoch: 1,
        next_sst_id: 31,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: vec![sst_meta(20, 0)],
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    *obj.truncate_missing_cursor_prefix.borrow_mut() = Some(Box::from("shard/11/manifest.edit/"));

    let Err(snap_err) = load_live_sst_snapshot_from_obj(&obj, scope).await else {
      return Err(Box::<dyn Error>::from(
        "truncated manifest.edit page without cursor must return error",
      ));
    };
    assert!(matches!(snap_err, CompactErr::Unavailable(_)));

    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope));
    let mut tracker = ScopeGcTracker::default();
    let Err(sweep_err) = gc.sweep_scope_if_manifest(100_000, 0, &mut tracker).await else {
      return Err(Box::<dyn Error>::from(
        "sweep_scope_if_manifest must fail closed when manifest.edit truncates",
      ));
    };
    assert!(matches!(sweep_err, CompactErr::Unavailable(_)));

    let batch = sweep_discovered_scopes_round(&obj, 100_000, 0, &mut tracker)
      .await?
      .batch;
    assert_eq!(batch.deleted_cnt, 0);
    assert_eq!(batch.failed_scope_li.len(), 1);
    assert_eq!(batch.failed_scope_li[0].0.as_ref(), scope);
    assert!(matches!(
      batch.failed_scope_li[0].1,
      CompactErr::Unavailable(_)
    ));

    assert!(sst_exists(&obj, scope, 1).await?);
    assert!(sst_exists(&obj, scope, 10).await?);
    assert!(sst_exists(&obj, scope, 20).await?);

    // Also verify `list_scope_sst_ids` fails closed on truncated `sst/` page without cursor.
    *obj.truncate_missing_cursor_prefix.borrow_mut() = Some(Box::from("shard/11/sst/"));
    let Err(sst_list_err) = gc.sweep_scope_if_manifest(100_000, 0, &mut tracker).await else {
      return Err(Box::<dyn Error>::from(
        "sweep_scope_if_manifest must fail closed when sst/ listing truncates",
      ));
    };
    assert!(matches!(sst_list_err, CompactErr::Unavailable(_)));
    assert!(sst_exists(&obj, scope, 1).await?);
    assert!(sst_exists(&obj, scope, 10).await?);
    assert!(sst_exists(&obj, scope, 20).await?);

    Ok(())
  }))
}

#[test]
fn sy1_21_non_truncated_page_with_cursor_stops_without_extra_list_call() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = FaultListObj::default();
    let scope = "22";
    init_watermark(&obj, scope, 10).await?;

    seed_sst(&obj, scope, 1).await?;
    seed_sst(&obj, scope, 10).await?;
    seed_sst(&obj, scope, 11).await?;

    put_manifest(
      &obj,
      &Manifest {
        shard_id: 22,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 20,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(10, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;
    put_edit(
      &obj,
      &VersionEdit {
        shard_id: 22,
        edit_seq: 2,
        epoch: 1,
        next_sst_id: 21,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        add_sst_li: vec![sst_meta(11, 0)],
        del_sst_id_li: Vec::new(),
        add_checkpoints: Vec::new(),
        del_checkpoint_id_li: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    *obj.spurious_cursor_when_complete.borrow_mut() = true;
    obj.list_reqs.borrow_mut().clear();

    let Some(snap) = load_live_sst_snapshot_from_obj(&obj, scope).await? else {
      return Err(Box::<dyn Error>::from(
        "snapshot must resolve when truncated is false",
      ));
    };
    assert_eq!(snap.manifest_ver, 2);
    let mut live_ids: Vec<u64> = snap.live_sst_li.iter().map(|id| id.0).collect();
    live_ids.sort_unstable();
    assert_eq!(live_ids, vec![10, 11]);
    {
      let reqs = obj.list_reqs.borrow();
      assert_eq!(reqs.len(), 1);
      assert_eq!(reqs[0].0.as_ref(), "shard/22/manifest.edit/");
    }

    obj.list_reqs.borrow_mut().clear();
    let gc = SafeGc::new(CompactionsStore::new(obj.clone(), scope));
    let mut tracker = ScopeGcTracker::default();
    let Some(rep) = gc.sweep_scope_if_manifest(100_000, 0, &mut tracker).await? else {
      return Err(Box::<dyn Error>::from(
        "sweep report must resolve when truncated is false",
      ));
    };
    assert_eq!(rep.deleted_sst_li, vec![SstId(1)]);
    assert_eq!(rep.kept_cnt, 2);
    assert!(!sst_exists(&obj, scope, 1).await?);
    assert!(sst_exists(&obj, scope, 10).await?);
    assert!(sst_exists(&obj, scope, 11).await?);

    let reqs = obj.list_reqs.borrow();
    let sst_calls = reqs
      .iter()
      .filter(|(prefix, _)| prefix.as_ref() == "shard/22/sst/")
      .count();
    let edit_calls = reqs
      .iter()
      .filter(|(prefix, _)| prefix.as_ref() == "shard/22/manifest.edit/")
      .count();
    assert_eq!(sst_calls, 1);
    assert_eq!(edit_calls, 1);

    Ok(())
  }))
}

#[test]
fn sy1_21_saturated_scope_a_does_not_starve_scope_b_and_reports_saturation() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    let scope_a = "101";
    let scope_b = "102";

    init_watermark(&obj, scope_a, 10).await?;
    init_watermark(&obj, scope_b, 10).await?;

    for id in 1..=12_u64 {
      seed_sst(&obj, scope_a, id).await?;
    }
    seed_sst(&obj, scope_a, 100).await?;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 101,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 200,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(100, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    for id in [1_u64, 2, 100] {
      seed_sst(&obj, scope_b, id).await?;
    }
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 102,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 200,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(100, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    let gc_a = SafeGc::new(CompactionsStore::new(obj.clone(), scope_a));
    let gc_b = SafeGc::new(CompactionsStore::new(obj.clone(), scope_b));
    let mut tracker = ScopeGcTracker::new(8);

    // Scope A fills the 8-slot tracker and reports 4 saturated observations.
    let Some(rep_a1) = gc_a
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from("missing gc report for scope A"));
    };
    assert!(rep_a1.deleted_sst_li.is_empty());
    assert_eq!(rep_a1.saturated_cnt, 4);

    // Scope B observes 2 new orphans while global capacity is full; fair eviction reclaims
    // 2 newest entries from bloated Scope A while preserving Scope A's 6 oldest entries.
    let Some(rep_b1) = gc_b
      .sweep_scope_if_manifest(1_000, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from("missing gc report for scope B"));
    };
    assert!(rep_b1.deleted_sst_li.is_empty());
    assert_eq!(tracker.evicted_cnt(), 2);

    // Advance beyond grace_ms: Scope B's new orphans must be swept cleanly.
    let Some(rep_b2) = gc_b
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from(
        "missing second gc report for scope B",
      ));
    };
    assert_eq!(rep_b2.deleted_sst_li, vec![SstId(1), SstId(2)]);
    assert!(!sst_exists(&obj, scope_b, 1).await?);
    assert!(!sst_exists(&obj, scope_b, 2).await?);
    assert!(sst_exists(&obj, scope_b, 100).await?);

    // Scope A also deletes its 6 surviving oldest orphans, then drains the remaining 6.
    let Some(rep_a2) = gc_a
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from(
        "missing second gc report for scope A",
      ));
    };
    assert_eq!(rep_a2.deleted_sst_li.len(), 6);
    // Scope B's sweep freed 2 global slots, so 2 of Scope A's 6 untracked orphans admit cleanly
    // while the remaining 4 report saturation until the next sweep drains all 6.
    assert_eq!(rep_a2.saturated_cnt, 4);
    let Some(rep_a3) = gc_a
      .sweep_scope_if_manifest(1_600, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from(
        "missing third gc report for scope A",
      ));
    };
    assert!(rep_a3.deleted_sst_li.is_empty());
    assert_eq!(rep_a3.saturated_cnt, 0);
    let Some(rep_a4) = gc_a
      .sweep_scope_if_manifest(2_200, 500, &mut tracker)
      .await?
    else {
      return Err(Box::<dyn Error>::from(
        "missing fourth gc report for scope A",
      ));
    };
    assert_eq!(rep_a4.deleted_sst_li.len(), 6);
    assert!(sst_exists(&obj, scope_a, 100).await?);

    Ok(())
  }))
}

#[test]
fn sy1_21_batch_sweep_and_per_scope_quota_enforce_isolation_and_signal() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let obj = MemObjStore::new();
    init_watermark(&obj, "201", 10).await?;
    init_watermark(&obj, "202", 10).await?;

    for id in 1..=10_u64 {
      seed_sst(&obj, "201", id).await?;
    }
    seed_sst(&obj, "201", 50).await?;
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 201,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(50, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    for id in [1_u64, 2, 50] {
      seed_sst(&obj, "202", id).await?;
    }
    put_manifest(
      &obj,
      &Manifest {
        shard_id: 202,
        epoch: 1,
        edit_seq: 1,
        next_sst_id: 100,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: vec![sst_meta(50, 1)],
        checkpoints: Vec::new(),
        reserved_sst_floor: 0,
        wal_replay_seq: 0,
      },
    )
    .await?;

    let mut tracker = ScopeGcTracker::new(6);
    let batch1 = sweep_discovered_scopes_round(&obj, 1_000, 500, &mut tracker)
      .await?
      .batch;
    assert_eq!(batch1.deleted_cnt, 0);
    assert!(batch1.saturated_cnt > 0);
    assert!(batch1.evicted_cnt > 0);

    let batch2 = sweep_discovered_scopes_round(&obj, 1_600, 500, &mut tracker)
      .await?
      .batch;
    assert!(batch2.deleted_cnt >= 4);
    assert!(!sst_exists(&obj, "202", 1).await?);
    assert!(!sst_exists(&obj, "202", 2).await?);
    assert!(sst_exists(&obj, "201", 50).await?);
    assert!(sst_exists(&obj, "202", 50).await?);

    // Explicit per-scope quota caps single-scope usage before global saturation occurs.
    let mut bounded = ScopeGcTracker::new(10).with_scope_quota(3);
    seed_sst(&obj, "202", 3).await?;
    let gc_201 = SafeGc::new(CompactionsStore::new(obj.clone(), "201"));
    let gc_202 = SafeGc::new(CompactionsStore::new(obj.clone(), "202"));
    let Some(r1) = gc_201
      .sweep_scope_if_manifest(3_000, 500, &mut bounded)
      .await?
    else {
      return Err(Box::<dyn Error>::from("missing bounded gc report for 201"));
    };
    assert!(r1.saturated_cnt > 0);

    let Some(r2) = gc_202
      .sweep_scope_if_manifest(3_000, 500, &mut bounded)
      .await?
    else {
      return Err(Box::<dyn Error>::from("missing bounded gc report for 202"));
    };
    assert_eq!(r2.saturated_cnt, 0);
    assert_eq!(bounded.evicted_cnt(), 0);

    let Some(r3) = gc_202
      .sweep_scope_if_manifest(3_600, 500, &mut bounded)
      .await?
    else {
      return Err(Box::<dyn Error>::from(
        "missing follow-up bounded gc report for 202",
      ));
    };
    assert_eq!(r3.deleted_sst_li, vec![SstId(3)]);
    assert!(!sst_exists(&obj, "202", 3).await?);

    Ok(())
  }))
}
