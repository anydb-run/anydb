//! Regression tests for `R5L5_04`, `R5L5_05`, and `R5L5_06` in `anydb_obj_pool`.

use std::{
  cell::{Cell, RefCell},
  error::Error,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{
  ClusterCfg, DriveSpec, ErasureSetCfg, MIN_PACKED_ITEM_BYTES, PoolCfg, PoolCluster, PoolErr,
  single_drive_profile,
};
use anydb_spi_obj::{
  CodecKind, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use blob_pack::TRAILER_LEN;
use crc32c_simd::crc32c;
use hio::{Runtime, spawn_local, time::sleep};
use icode::{Decode, Encode};

type TestRes = Result<(), Box<dyn Error>>;

fn rt_new() -> Result<Runtime, Box<dyn Error>> {
  match Runtime::new() {
    Ok(rt) => Ok(rt),
    Err(err) => Err(format!("runtime init failed: {err:?}").into()),
  }
}

async fn join_res<T: 'static>(handle: hio::JoinHandle<T>) -> Result<T, Box<dyn Error>> {
  match handle.await {
    Ok(v) => Ok(v),
    Err(err) => Err(format!("task join failed: {err:?}").into()),
  }
}

#[derive(Clone, Default)]
struct ReconcileRaceMeta {
  inner: MemObjStore,
  list_obj_seen: Rc<Cell<bool>>,
  cas_entered: Rc<Cell<bool>>,
  cas_release: Rc<Cell<bool>>,
  cas_hook_fired: Rc<Cell<bool>>,
}

impl ObjStore for ReconcileRaceMeta {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == "sys/pool/stats/aux"
      && self.list_obj_seen.get()
      && !self.cas_hook_fired.get()
    {
      self.cas_hook_fired.set(true);
      self.cas_entered.set(true);
      while !self.cas_release.get() {
        sleep(Duration::from_millis(1)).await;
      }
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    if req.prefix.as_ref() == "sys/pool/obj/" {
      self.list_obj_seen.set(true);
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn r5l5_04_reconcile_preserves_concurrent_deltas_across_scan_and_cas() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = ReconcileRaceMeta::default();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("r5l5-04-d{i}"), s.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(2, 1, 512)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

    // Phase 1: pre-scan objects, pack volume, and dedup/pack-dead deltas.
    let k1 = ObjKey::parse("a_01")?;
    let k2 = ObjKey::parse("m_02")?;
    let pack_k = ObjKey::parse("p_03")?;
    let payload_1k = vec![0x11_u8; 1024];
    cluster
      .put_ec(
        &k1,
        &payload_1k,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    cluster
      .put_ec(
        &k2,
        &payload_1k,
        PutCond::if_absent().with_codec(CodecKind::Raw),
      )
      .await?;
    let needle = vec![0x22_u8; MIN_PACKED_ITEM_BYTES];
    cluster
      .put_ec_packed_batch(&pack_k, 1, &[(1, &needle)], PutCond::if_absent())
      .await?;
    cluster.record_blob_ref_delta(2000, 1000);
    cluster.record_pack_stat_delta(0, -100);

    // Phase 2 & 3: spawn concurrent writes during page_pause and CAS meta.put windows.
    let c_scan = cluster.clone();
    let scan_task = spawn_local(async move {
      sleep(Duration::from_millis(2)).await;
      let kz = ObjKey::parse("z_during_pause")?;
      c_scan
        .put_ec(
          &kz,
          &vec![0x33_u8; 2048],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await
    });

    let c_cas = cluster.clone();
    let m_cas = meta.clone();
    let cas_task = spawn_local(async move {
      while !m_cas.cas_entered.get() {
        sleep(Duration::from_millis(1)).await;
      }
      let ka = ObjKey::parse("a_during_cas")?;
      c_cas
        .put_ec(
          &ka,
          &vec![0x44_u8; 4096],
          PutCond::if_absent().with_codec(CodecKind::Raw),
        )
        .await?;
      c_cas.record_blob_ref_delta(4000, 2000);
      c_cas.record_pack_stat_delta(0, -300);
      m_cas.cas_release.set(true);
      Ok::<(), PoolErr>(())
    });

    let reconciled = cluster
      .reconcile_storage_stats_paged(1, Duration::from_millis(4))
      .await?;
    join_res(scan_task).await??;
    join_res(cas_task).await??;

    let want_logical = 1024 + 1024 + 2048 + 4096;
    assert_eq!(reconciled.live_obj_cnt, 4);
    assert_eq!(reconciled.logical_bytes, want_logical);
    assert_eq!(reconciled.dedup_logical_bytes, 6000);
    assert_eq!(reconciled.dedup_unique_bytes, 3000);
    assert_eq!(
      reconciled.pack_live_bytes,
      (MIN_PACKED_ITEM_BYTES as u64) - 400
    );
    assert_eq!(cluster.storage_stats(), reconciled);

    drop(cluster);
    let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;
    assert_eq!(reopened.storage_stats(), reconciled);
    Ok(())
  })
}

#[derive(Clone, Default)]
struct CountingMetaStore {
  inner: MemObjStore,
  get_keys: Rc<RefCell<Vec<String>>>,
}

impl CountingMetaStore {
  fn clear(&self) {
    self.get_keys.borrow_mut().clear();
  }

  fn get_cnt_for(&self, key: &str) -> usize {
    self
      .get_keys
      .borrow()
      .iter()
      .filter(|k| k.as_str() == key)
      .count()
  }
}

impl ObjStore for CountingMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_keys.borrow_mut().push(key.as_str().to_owned());
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct RangeRecordDrive {
  inner: MemObjStore,
  range_calls: Rc<RefCell<Vec<RangeSpec>>>,
}

impl ObjStore for RangeRecordDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_calls.borrow_mut().push(range);
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn r5l5_05_pack_reads_and_compaction_use_single_meta_snapshot() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = CountingMetaStore::default();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("r5l5-05-d{i}"), s.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(2, 1, 512)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    let old_pack = ObjKey::parse("pack/r5l5_05_old")?;
    let mut payloads = Vec::new();
    for idx in 0..32_u64 {
      payloads.push((idx + 1, vec![(idx as u8).wrapping_add(1); 1024]));
    }
    let refs: Vec<(u64, &[u8])> = payloads.iter().map(|(id, b)| (*id, b.as_slice())).collect();
    cluster
      .put_ec_packed_batch(&old_pack, 100, &refs, PutCond::if_absent())
      .await?;

    // Uncached needle lookup issues exactly 1 meta_store.get instead of 4.
    meta.clear();
    let got = cluster.get_ec_packed_needle(&old_pack, 17).await?;
    assert_eq!(got, payloads[16].1);
    assert_eq!(meta.get_cnt_for("sys/pool/obj/pack/r5l5_05_old"), 1);

    // Compacting 32 live needles reads old_pack metadata once during read/migration (+1 in delete_ec).
    let live_ids: Vec<u64> = (1..=32).collect();
    let new_pack = ObjKey::parse("pack/r5l5_05_new")?;
    meta.clear();
    let compacted = cluster
      .compact_packed_volume(&old_pack, &new_pack, 101, &live_ids, PutCond::if_absent())
      .await?;
    assert!(compacted.is_some());
    let old_gets = meta.get_cnt_for("sys/pool/obj/pack/r5l5_05_old");
    assert!(
      old_gets <= 2,
      "expected 1 snapshot read (+1 delete_ec), got {old_gets}"
    );
    assert_eq!(
      cluster.get_ec_packed_needle(&new_pack, 32).await?,
      payloads[31].1
    );
    Ok(())
  })
}

#[test]
fn r5l5_05_tampered_pack_trailer_index_bounds_rejected_before_index_read() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = MemObjStore::new();
    let drive = RangeRecordDrive::default();
    let cfg = PoolCfg::new(
      PoolId(1),
      single_drive_profile(512),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("r5l5-05-single", drive.clone())],
      }],
    );
    let cluster = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;

    let pack_key = ObjKey::parse("pack/r5l5_05_tamper")?;
    cluster
      .put_ec_packed_batch(&pack_key, 7, &[(1, b"alpha-needle")], PutCond::if_absent())
      .await?;

    let page = drive.list_page(&ListPageReq::prefix("", 16)).await?;
    assert_eq!(page.item_li.len(), 1);
    let shard_key = &page.item_li[0].key;
    let mut raw = drive.inner.get(shard_key).await?.data;
    let trailer_off = raw.len() - TRAILER_LEN;

    // Push `index_offset` past `trailer_off` so bounds check fails before issuing index range_read.
    let bad_idx_off = (trailer_off as u64) + 8;
    raw[trailer_off + 18..trailer_off + 26].copy_from_slice(&bad_idx_off.to_le_bytes());
    let tcrc = crc32c(&raw[trailer_off..trailer_off + 30]);
    raw[trailer_off + 30..trailer_off + 34].copy_from_slice(&tcrc.to_le_bytes());
    drive
      .inner
      .put(shard_key, &raw, PutCond::overwrite())
      .await?;

    drive.range_calls.borrow_mut().clear();
    let err = match cluster.get_ec_packed_needle(&pack_key, 1).await {
      Ok(_) => return Err("tampered trailer bounds must fail".into()),
      Err(err) => err,
    };
    assert!(matches!(err, PoolErr::Obj(ObjErr::Corrupt { .. })));
    assert_eq!(
      drive.range_calls.borrow().len(),
      1,
      "index range_read must not be issued after trailer bounds mismatch"
    );
    Ok(())
  })
}

#[derive(Encode, Decode)]
struct ProbeChunkRow {
  raw_len: u32,
  stored_len: u32,
  stored_crc32c: u32,
  flags: u8,
}

#[derive(Encode, Decode)]
struct ProbeObjEntry {
  kind: u8,
  data_cnt: u8,
  parity_cnt: u8,
  stripe_byte: u32,
  pool_id: u32,
  set_id: u32,
  orig_len: u64,
  etag: u64,
  checksum_alg: u8,
  checksum_val: u32,
  epoch: u64,
  version: u64,
  flags: u8,
  chunks: Vec<ProbeChunkRow>,
  #[icode(default)]
  pack_needle_bytes: Option<u64>,
  #[icode(default)]
  inline_data: Option<Vec<u8>>,
  #[icode(default)]
  chunk_tiers: Option<Vec<(u16, u32)>>,
}

#[test]
fn r5l5_06_rejects_unknown_obj_entry_reserved_flag_bits() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
    let drive_li = drives
      .iter()
      .enumerate()
      .map(|(i, s)| DriveSpec::new(format!("r5l5-06-d{i}"), s.clone()))
      .collect();
    let cfg = PoolCfg::new(
      PoolId(1),
      EcProfile::new(2, 1, 512)?,
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li,
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    let key = ObjKey::parse("r5l5_06/reserved_flags")?;
    cluster
      .put_inline(&key, b"flag-mask-check", PutCond::if_absent())
      .await?;

    let entry_key = ObjKey::parse("sys/pool/obj/r5l5_06/reserved_flags")?;
    let raw_entry = meta.get(&entry_key).await?;
    let body = &raw_entry.data[6..raw_entry.data.len() - 4];
    let mut entry: ProbeObjEntry = icode::decode(&body[6..])?;
    entry.flags |= 0x80;

    let mut patched = Vec::with_capacity(128);
    patched.extend_from_slice(b"POBJ");
    patched.extend_from_slice(&4_u16.to_le_bytes());
    patched.extend_from_slice(&body[..6]);
    patched.extend_from_slice(&icode::encode(&entry));
    let crc = crc32c(&patched);
    patched.extend_from_slice(&crc.to_le_bytes());
    meta
      .put(
        &entry_key,
        &patched,
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;

    let err = match cluster.get_ec(&key).await {
      Ok(_) => return Err("reserved flag bit 0x80 must be rejected".into()),
      Err(err) => err,
    };
    assert!(matches!(err, PoolErr::Obj(ObjErr::Corrupt { .. })));
    Ok(())
  })
}

#[derive(Clone, Default)]
struct ConflictMetaFaultStore {
  inner: MemObjStore,
  fail_next_get_key: Rc<RefCell<Option<String>>>,
}

impl ObjStore for ConflictMetaFaultStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let should_fail = self
      .fail_next_get_key
      .borrow()
      .as_deref()
      .is_some_and(|target| target == key.as_str());
    if should_fail {
      *self.fail_next_get_key.borrow_mut() = None;
      return Err(ObjErr::Backend("injected meta get failure".into()));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[derive(Clone, Default)]
struct PauseDrive {
  inner: MemObjStore,
  pause_next_put: Rc<Cell<bool>>,
  put_entered: Rc<Cell<bool>>,
  release_put: Rc<Cell<bool>>,
}

impl ObjStore for PauseDrive {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if self.pause_next_put.replace(false) {
      self.put_entered.set(true);
      while !self.release_put.get() {
        sleep(Duration::from_millis(1)).await;
      }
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

#[test]
fn r5l5_06_commit_cas_conflict_propagates_meta_get_error() -> TestRes {
  let rt = rt_new()?;
  rt.block_on(async {
    let meta = ConflictMetaFaultStore::default();
    let drive = PauseDrive::default();
    let cfg = PoolCfg::new(
      PoolId(1),
      single_drive_profile(512),
      1,
      vec![ErasureSetCfg {
        set_id: SetId(0),
        drive_li: vec![DriveSpec::new("r5l5-06-cas-d0", drive.clone())],
      }],
    );
    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg]).await?;

    // Case 1: VersionConflict branch in commit_cas_entry propagates meta.get error.
    let key_vc = ObjKey::parse("r5l5_06/vc_fault")?;
    let m1 = cluster.put_ec(&key_vc, b"v1", PutCond::if_absent()).await?;

    drive.pause_next_put.set(true);
    let c1 = cluster.clone();
    let k1 = key_vc.clone();
    let t_vc = spawn_local(async move {
      c1.put_ec(&k1, b"v2-stale", PutCond::if_version(m1.version))
        .await
    });
    while !drive.put_entered.get() {
      sleep(Duration::from_millis(1)).await;
    }
    // Race winner advances key_vc before t_vc reaches commit_cas_entry.
    cluster
      .put_ec(&key_vc, b"v2-winner", PutCond::if_version(m1.version))
      .await?;
    *meta.fail_next_get_key.borrow_mut() = Some("sys/pool/obj/r5l5_06/vc_fault".to_owned());
    drive.release_put.set(true);
    let vc_res = join_res(t_vc).await?;
    assert!(matches!(vc_res, Err(PoolErr::Obj(ObjErr::Backend(_)))));

    // Case 2: AlreadyExists + IfVersion(0) branch in commit_cas_entry propagates meta.get error.
    let key_ae = ObjKey::parse("r5l5_06/ae_fault")?;
    drive.put_entered.set(false);
    drive.release_put.set(false);
    drive.pause_next_put.set(true);
    let c2 = cluster.clone();
    let k2 = key_ae.clone();
    let t_ae =
      spawn_local(async move { c2.put_ec(&k2, b"init-stale", PutCond::if_version(0)).await });
    while !drive.put_entered.get() {
      sleep(Duration::from_millis(1)).await;
    }
    cluster
      .put_ec(&key_ae, b"init-winner", PutCond::if_absent())
      .await?;
    *meta.fail_next_get_key.borrow_mut() = Some("sys/pool/obj/r5l5_06/ae_fault".to_owned());
    drive.release_put.set(true);
    let ae_res = join_res(t_ae).await?;
    assert!(matches!(ae_res, Err(PoolErr::Obj(ObjErr::Backend(_)))));
    Ok(())
  })
}
