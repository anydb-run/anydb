//! LR2_24 regression tests: packed volume relocation metadata/stats fidelity,
//! dual CAS failure orphan recovery, concurrent `prepared` rollback conflict GC,
//! and preserving the 30s `gc_grace` window on uncertain delete/overwrite races.

use core::{error::Error, future::Future, mem};
use std::{
  cell::RefCell,
  io::{Error as IoError, ErrorKind},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, ExtentKeyCodec, PoolCfg, PoolCluster, PoolErr,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PackWriteItem, PutCond, RangeSpec, ReadPage, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use ec_stripe::EcProfile;
use hio::Runtime;
use ihash::hash64;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;
type TestCluster = PoolCluster<MemObjStore, FaultMeta>;

const OBJ_ENTRY_PREFIX: &str = "sys/pool/obj/";
const GC_UNPUB_PREFIX: &str = "sys/pool/gc/0/";
const GC_OBSOLETE_PREFIX: &str = "sys/pool/gc/1/";
const HANDOFF_PREFIX: &str = "sys/pool/handoff/";
const GRACE: Duration = Duration::from_secs(30);

#[derive(Clone, Default)]
enum ObjPutFault {
  #[default]
  None,
  /// Fail `meta.put` with timeout and arm `UnresolvedPrepare` for subsequent `meta.get`.
  TimeoutAndBreakRead { reject_gc: bool },
  /// Commit to `inner`, delete the key to simulate a concurrent delete, then return timeout.
  TimeoutAfterDelete,
  /// Overwrite with peer entry bytes to simulate a concurrent overwrite, then return timeout.
  TimeoutAfterOverwrite(Vec<u8>),
  /// Return `VersionConflict` without mutating `inner` (simulates rolled-back `prepared` slot).
  ConflictWithoutWrite { expected: u64, actual: u64 },
}

#[derive(Default)]
struct FaultState {
  obj_put_fault: ObjPutFault,
  break_obj_get: bool,
  reject_gc_and_handoff: bool,
}

#[derive(Clone)]
struct FaultMeta {
  inner: MemObjStore,
  state: Rc<RefCell<FaultState>>,
}

impl FaultMeta {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      state: Rc::new(RefCell::new(FaultState::default())),
    }
  }

  fn set_obj_put_fault(&self, fault: ObjPutFault) {
    self.state.borrow_mut().obj_put_fault = fault;
  }

  fn clear_faults(&self) {
    *self.state.borrow_mut() = FaultState::default();
  }
}

fn timeout_err() -> ObjErr {
  ObjErr::Io(Box::new(IoError::new(ErrorKind::TimedOut, "meta timeout")))
}

impl ObjStore for FaultMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let raw = key.as_str();
    if self.state.borrow().reject_gc_and_handoff
      && (raw.starts_with("sys/pool/gc/") || raw.starts_with(HANDOFF_PREFIX))
    {
      return Err(timeout_err());
    }
    if raw.starts_with(OBJ_ENTRY_PREFIX) {
      let fault = mem::take(&mut self.state.borrow_mut().obj_put_fault);
      match fault {
        ObjPutFault::None => {}
        ObjPutFault::TimeoutAndBreakRead { reject_gc } => {
          let mut st = self.state.borrow_mut();
          st.break_obj_get = true;
          st.reject_gc_and_handoff = reject_gc;
          return Err(timeout_err());
        }
        ObjPutFault::TimeoutAfterDelete => {
          self.inner.put(key, data, cond).await?;
          let _ = self.inner.delete(key, DeleteCond::any()).await?;
          return Err(timeout_err());
        }
        ObjPutFault::TimeoutAfterOverwrite(peer_bytes) => {
          let _ = self
            .inner
            .put(
              key,
              &peer_bytes,
              PutCond::overwrite().with_codec(CodecKind::Raw),
            )
            .await?;
          return Err(timeout_err());
        }
        ObjPutFault::ConflictWithoutWrite { expected, actual } => {
          return Err(ObjErr::VersionConflict { expected, actual });
        }
      }
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if self.state.borrow().break_obj_get && key.as_str().starts_with(OBJ_ENTRY_PREFIX) {
      return Err(ObjErr::UnresolvedPrepare("pending prepare slot"));
    }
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

  async fn read_page(&self, req: ReadPageReq<'_>) -> ObjResult<ReadPage> {
    self.inner.read_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw).map_err(|err| format!("invalid key `{raw}`: {err}"))?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn make_drives() -> Vec<MemObjStore> {
  (0..3).map(|_| MemObjStore::new()).collect()
}

fn make_pool_cfg(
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
    100,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li,
    }],
  ))
}

async fn open_two_pool(
  meta: &FaultMeta,
) -> TestResult<(TestCluster, Vec<MemObjStore>, Vec<MemObjStore>)> {
  let p1_drives = make_drives();
  let p2_drives = make_drives();
  let p1 = make_pool_cfg(1, "p1", &p1_drives)?;
  let p2 = make_pool_cfg(2, "p2", &p2_drives)?;
  let cfg = ClusterCfg {
    gc_grace: GRACE,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta.clone(), cfg, vec![p1]).await?;
  let ticket = cluster.preflight_expand(p2)?;
  cluster.commit_expand_persisted(ticket).await?;
  Ok((cluster, p1_drives, p2_drives))
}

async fn open_single_pool(meta: &FaultMeta) -> TestResult<(TestCluster, Vec<MemObjStore>)> {
  let p1_drives = make_drives();
  let p1 = make_pool_cfg(1, "s1", &p1_drives)?;
  let cfg = ClusterCfg {
    gc_grace: GRACE,
    ..ClusterCfg::default()
  };
  let cluster = PoolCluster::open(meta.clone(), cfg, vec![p1]).await?;
  Ok((cluster, p1_drives))
}

async fn prefix_cnt(meta: &MemObjStore, prefix: &str) -> TestResult<usize> {
  Ok(
    meta
      .list_page(&ListPageReq::prefix(prefix, 256))
      .await?
      .item_li
      .len(),
  )
}

async fn count_shards(drives: &[MemObjStore], frag: &str) -> TestResult<usize> {
  let target_hash = hash64(frag.as_bytes());
  let mut total = 0_usize;
  for drv in drives {
    let page = drv.list_page(&ListPageReq::prefix("", 512)).await?;
    total += page
      .item_li
      .iter()
      .filter(|m| {
        ExtentKeyCodec::decode_shard_key(m.key.as_str())
          .is_some_and(|(ext, ..)| ext.obj_hash == target_hash)
      })
      .count();
  }
  Ok(total)
}

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[test]
fn lr2_24_relocate_packed_volume_preserves_meta_and_stats() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, ..) = open_two_pool(&meta).await?;
    // Pin writes to pool 1 so the packed volume deterministically starts there.
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    cluster.set_pool_weight_persisted(PoolId(1), 100).await?;

    let pack_key = k("lr2_24/pack-01")?;
    let p0 = vec![0x11_u8; 25_000];
    let p1 = vec![0x22_u8; 25_000];
    let p2 = vec![0x33_u8; 25_000];
    let p3 = vec![0x44_u8; 25_000];
    let items = [
      PackWriteItem {
        blob_id: 1,
        data: &p0,
      },
      PackWriteItem {
        blob_id: 2,
        data: &p1,
      },
      PackWriteItem {
        blob_id: 3,
        data: &p2,
      },
      PackWriteItem {
        blob_id: 4,
        data: &p3,
      },
    ];
    let sealed = cluster
      .put_packed_batch(&pack_key, 42, &items, raw_absent())
      .await?;
    assert_eq!(sealed.live_bytes, 100_000);
    // Record partial dead bytes to ensure unchanged pack relocation does not clamp them away.
    cluster.record_pack_stat_delta(0, -10_000);
    let before = cluster.storage_stats();
    assert_eq!(before.live_obj_cnt, 0);
    assert_eq!(before.pack_total_bytes, sealed.meta.size_byte);
    assert_eq!(before.pack_live_bytes, 90_000);

    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let raw_pack = cluster.get_ec(&pack_key).await?;
    let staged = cluster
      .stage_relocate_put(&pack_key, &raw_pack, raw_over(), PoolId(1), Some(PoolId(2)))
      .await?;
    let moved = cluster
      .commit_relocate_cas(&pack_key, PoolId(1), sealed.meta.version, staged.version)
      .await?;
    assert!(moved);
    let dst_meta = cluster.head_ec_in_pool(&pack_key, PoolId(2)).await?;
    assert_eq!(dst_meta.version, staged.version);

    let after = cluster.storage_stats();
    assert_eq!(after.live_obj_cnt, 0);
    assert_eq!(after.pack_total_bytes, before.pack_total_bytes);
    assert_eq!(after.pack_live_bytes, 90_000);

    let reconciled = cluster
      .reconcile_storage_stats_paged(64, Duration::ZERO)
      .await?;
    assert_eq!(reconciled.live_obj_cnt, 0);
    assert_eq!(reconciled.pack_total_bytes, before.pack_total_bytes);
    assert_eq!(reconciled.pack_live_bytes, 90_000);

    let got = cluster
      .get_packed_needle_at(&pack_key, sealed.needles[2])
      .await?;
    assert_eq!(got, p2);
    Ok(())
  })
}

#[test]
fn lr2_24_dual_cas_failure_relocate_enqueues_obsolete_orphan() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, p1_drives, p2_drives) = open_two_pool(&meta).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let key = k("lr2_24/reloc-dual-fail")?;
    let payload = vec![0x55_u8; 24 * 1024];
    let src_meta = cluster.put_ec(&key, &payload, raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;

    let staged = cluster
      .stage_relocate_put(&key, &payload, raw_over(), PoolId(1), Some(PoolId(2)))
      .await?;
    assert_eq!(count_shards(&p2_drives, key.as_str()).await?, 3);

    meta.set_obj_put_fault(ObjPutFault::TimeoutAndBreakRead { reject_gc: false });
    let err = cluster
      .commit_relocate_cas(&key, PoolId(1), src_meta.version, staged.version)
      .await
      .err()
      .ok_or("expected dual failure error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Io(_))));

    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);

    meta.clear_faults();
    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 1);
    assert_eq!(
      cluster
        .run_gc_pass_at(t0 + Duration::from_secs(29), 64)
        .await?
        .deferred_grace,
      1
    );
    assert_eq!(count_shards(&p2_drives, key.as_str()).await?, 3);

    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (1, 3));
    assert_eq!(count_shards(&p2_drives, key.as_str()).await?, 0);
    assert_eq!(count_shards(&p1_drives, key.as_str()).await?, 3);
    Ok(())
  })
}

#[test]
fn lr2_24_dual_cas_failure_and_gc_failure_restores_staged() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, ..) = open_two_pool(&meta).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let key = k("lr2_24/reloc-restore")?;
    let payload = vec![0x66_u8; 24 * 1024];
    let src_meta = cluster.put_ec(&key, &payload, raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;

    let staged = cluster
      .stage_relocate_put(&key, &payload, raw_over(), PoolId(1), Some(PoolId(2)))
      .await?;

    meta.set_obj_put_fault(ObjPutFault::TimeoutAndBreakRead { reject_gc: true });
    let err = cluster
      .commit_relocate_cas(&key, PoolId(1), src_meta.version, staged.version)
      .await
      .err()
      .ok_or("expected dual failure error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 0);
    // Only the pre-CAS `old_handoff` exists; the staged orphan could not be persisted.
    assert_eq!(prefix_cnt(&meta.inner, HANDOFF_PREFIX).await?, 1);

    // Coordinates must still be retained with must_obsolete so discard keeps Obsolete grace.
    meta.clear_faults();
    cluster
      .discard_staged_relocate(&key, staged.version)
      .await?;
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    Ok(())
  })
}

#[test]
fn lr2_24_dual_cas_failure_commit_enqueues_obsolete_orphan() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    let key = k("lr2_24/commit-dual-fail")?;
    let v1 = vec![0x21_u8; 24 * 1024];
    let v2 = vec![0x22_u8; 24 * 1024];
    cluster.put_ec(&key, &v1, raw_absent()).await?;

    meta.set_obj_put_fault(ObjPutFault::TimeoutAndBreakRead { reject_gc: false });
    let err = cluster
      .put_ec(&key, &v2, raw_over())
      .await
      .err()
      .ok_or("expected dual failure error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);

    meta.clear_faults();
    assert_eq!(cluster.get_ec(&key).await?, v1);
    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 1);
    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (1, 3));
    assert_eq!(count_shards(&drives, key.as_str()).await?, 3);
    assert_eq!(cluster.get_ec(&key).await?, v1);
    Ok(())
  })
}

#[test]
fn lr2_24_prepared_rollback_conflict_enqueues_orphan() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    let key = k("lr2_24/prepared-rollback")?;
    let v1 = vec![0x31_u8; 24 * 1024];
    let v2 = vec![0x32_u8; 24 * 1024];
    let m1 = cluster.put_ec(&key, &v1, raw_absent()).await?;

    meta.set_obj_put_fault(ObjPutFault::ConflictWithoutWrite {
      expected: 1,
      actual: 2,
    });
    let err = cluster
      .put_ec(&key, &v2, raw_over())
      .await
      .err()
      .ok_or("expected version conflict")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::VersionConflict { .. })));
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 1);
    assert_eq!(cluster.head_ec(&key).await?.version, m1.version);

    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 1);
    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (1, 3));
    assert_eq!(count_shards(&drives, key.as_str()).await?, 3);
    assert_eq!(cluster.get_ec(&key).await?, v1);
    Ok(())
  })
}

#[test]
fn lr2_24_timeout_then_concurrent_delete_uses_obsolete_grace() -> TestResult {
  run_test(async {
    // Path 1: `commit_cas_entry` timeout after a peer deleted the committed entry.
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    let key = k("lr2_24/commit-del-race")?;
    let v1 = vec![0x41_u8; 24 * 1024];
    let v2 = vec![0x42_u8; 24 * 1024];
    cluster.put_ec(&key, &v1, raw_absent()).await?;

    meta.set_obj_put_fault(ObjPutFault::TimeoutAfterDelete);
    let err = cluster
      .put_ec(&key, &v2, raw_over())
      .await
      .err()
      .ok_or("expected timeout error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 2);

    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 2);
    assert_eq!(
      cluster
        .run_gc_pass_at(t0 + Duration::from_secs(29), 64)
        .await?
        .deferred_grace,
      2
    );
    assert_eq!(count_shards(&drives, key.as_str()).await?, 6);
    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (2, 6));
    assert_eq!(count_shards(&drives, key.as_str()).await?, 0);

    // Path 2: `commit_relocate_cas` timeout after a peer deleted the committed entry.
    let meta2 = FaultMeta::new();
    let (cluster2, p1_drives, p2_drives) = open_two_pool(&meta2).await?;
    cluster2.set_pool_weight_persisted(PoolId(2), 0).await?;
    let rkey = k("lr2_24/reloc-del-race")?;
    let src_meta = cluster2.put_ec(&rkey, &v1, raw_absent()).await?;
    cluster2.set_pool_weight_persisted(PoolId(2), 100).await?;
    let staged = cluster2
      .stage_relocate_put(&rkey, &v1, raw_over(), PoolId(1), Some(PoolId(2)))
      .await?;

    meta2.set_obj_put_fault(ObjPutFault::TimeoutAfterDelete);
    let err2 = cluster2
      .commit_relocate_cas(&rkey, PoolId(1), src_meta.version, staged.version)
      .await
      .err()
      .ok_or("expected timeout error")?;
    assert!(matches!(err2, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(prefix_cnt(&meta2.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta2.inner, GC_OBSOLETE_PREFIX).await?, 2);

    let t1 = Instant::now();
    assert_eq!(cluster2.run_gc_pass_at(t1, 64).await?.deferred_grace, 2);
    assert_eq!(count_shards(&p2_drives, rkey.as_str()).await?, 3);
    let swept2 = cluster2.run_gc_pass_at(t1 + GRACE, 64).await?;
    assert_eq!((swept2.reclaimed_intents, swept2.deleted_shards), (2, 6));
    assert_eq!(count_shards(&p1_drives, rkey.as_str()).await?, 0);
    assert_eq!(count_shards(&p2_drives, rkey.as_str()).await?, 0);
    Ok(())
  })
}

#[test]
fn lr2_24_timeout_then_concurrent_overwrite_uses_obsolete_grace() -> TestResult {
  run_test(async {
    let meta = FaultMeta::new();
    let (cluster, drives) = open_single_pool(&meta).await?;
    let key = k("lr2_24/commit-overwrite-race")?;
    let peer_key = k("lr2_24/peer-entry")?;
    let v1 = vec![0x71_u8; 24 * 1024];
    let v2 = vec![0x72_u8; 24 * 1024];
    cluster.put_ec(&key, &v1, raw_absent()).await?;
    cluster.put_ec(&peer_key, &v1, raw_absent()).await?;
    let peer_entry = meta
      .inner
      .get(&k(&format!("{OBJ_ENTRY_PREFIX}{}", peer_key.as_str()))?)
      .await?
      .data;

    meta.set_obj_put_fault(ObjPutFault::TimeoutAfterOverwrite(peer_entry));
    let err = cluster
      .put_ec(&key, &v2, raw_over())
      .await
      .err()
      .ok_or("expected timeout error")?;
    assert!(matches!(err, PoolErr::Obj(ObjErr::Io(_))));
    assert_eq!(prefix_cnt(&meta.inner, GC_UNPUB_PREFIX).await?, 0);
    assert_eq!(prefix_cnt(&meta.inner, GC_OBSOLETE_PREFIX).await?, 2);

    let t0 = Instant::now();
    assert_eq!(cluster.run_gc_pass_at(t0, 64).await?.deferred_grace, 2);
    assert_eq!(count_shards(&drives, key.as_str()).await?, 6);
    let swept = cluster.run_gc_pass_at(t0 + GRACE, 64).await?;
    assert_eq!((swept.reclaimed_intents, swept.deleted_shards), (2, 6));
    assert_eq!(count_shards(&drives, key.as_str()).await?, 0);
    Ok(())
  })
}
