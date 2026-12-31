//! GV3_43 regression tests: paged reconciliation recomputes telemetry from surviving
//! pack volumes and reads inline entries without fetching inline payload bytes.

use core::{cell::Cell, error::Error as StdError};
use std::{rc::Rc, time::Duration};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{ClusterCfg, DriveSpec, ErasureSetCfg, PoolCfg, PoolCluster};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use crc32c_simd::crc32c;
use ec_stripe::EcProfile;
use icode::{Decode, Encode};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

const AUTH_HEAD_KEY: &str = "sys/pool/stats/aux";

#[derive(Clone, Default)]
struct CountingMetaStore {
  inner: MemObjStore,
  obj_read_bytes: Rc<Cell<usize>>,
}

impl CountingMetaStore {
  fn reset(&self) {
    self.obj_read_bytes.set(0);
  }
}

impl ObjStore for CountingMetaStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let obj = self.inner.get(key).await?;
    if key.as_str().starts_with("sys/pool/obj/") {
      self
        .obj_read_bytes
        .set(self.obj_read_bytes.get().saturating_add(obj.data.len()));
    }
    Ok(obj)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    let bytes = self.inner.range_read(key, range).await?;
    if key.as_str().starts_with("sys/pool/obj/") {
      self
        .obj_read_bytes
        .set(self.obj_read_bytes.get().saturating_add(bytes.len()));
    }
    Ok(bytes)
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

#[derive(Encode, Decode)]
struct WireAuxStats {
  live_obj_cnt: u64,
  logical_bytes: u64,
  stored_bytes: u64,
  physical_shard_bytes: u64,
  pack_total_bytes: u64,
  pack_raw_needle_bytes: u64,
  pack_dead_reported_bytes: u64,
  dedup_logical_bytes: u64,
  dedup_unique_bytes: u64,
  max_ver_watermark: u64,
}

fn make_pool(drives: &[MemObjStore]) -> PoolCfg<MemObjStore> {
  let drive_li = drives
    .iter()
    .enumerate()
    .map(|(idx, d)| DriveSpec::new(format!("gv3-43-d{idx}"), d.clone()))
    .collect();
  PoolCfg::new(
    PoolId(1),
    EcProfile::new(2, 1, 512).unwrap(),
    10,
    vec![ErasureSetCfg {
      set_id: SetId(1),
      drive_li,
    }],
  )
}

async fn tamper_aux_dead(meta: &CountingMetaStore, dead: u64) -> TestResult {
  let aux_key = ObjKey::parse(AUTH_HEAD_KEY)?;
  let raw = meta.inner.get(&aux_key).await?.data;
  let body = &raw[6..raw.len() - 4];
  let mut wire: WireAuxStats = icode::decode(body)?;
  wire.pack_dead_reported_bytes = dead;
  wire.pack_raw_needle_bytes = dead.saturating_add(7);
  let payload = icode::encode(&wire);
  let mut patched = Vec::with_capacity(6 + payload.len() + 4);
  patched.extend_from_slice(b"PSTA");
  patched.extend_from_slice(&2_u16.to_le_bytes());
  patched.extend_from_slice(&payload);
  let crc = crc32c(&patched);
  patched.extend_from_slice(&crc.to_le_bytes());
  meta
    .inner
    .put(&aux_key, &patched, PutCond::overwrite())
    .await?;
  Ok(())
}

async fn tamper_pack_needle_bytes(meta: &CountingMetaStore) -> TestResult {
  let entry_key = ObjKey::parse("sys/pool/obj/gv3_43/pack")?;
  let raw = meta.inner.get(&entry_key).await?.data;
  // Fixed POBJ header: presence byte at offset 16, pack_needle_bytes at 45..53,
  // and header CRC32C at 69..73.
  let mut patched = raw[..raw.len() - 4].to_vec();
  patched[16] |= 0x02;
  patched[45..53].copy_from_slice(&1_u64.to_le_bytes());
  let head_crc = crc32c(&patched[..69]);
  patched[69..73].copy_from_slice(&head_crc.to_le_bytes());
  let crc = crc32c(&patched);
  patched.extend_from_slice(&crc.to_le_bytes());
  meta
    .inner
    .put(&entry_key, &patched, PutCond::overwrite())
    .await?;
  Ok(())
}

#[hio::test]
async fn gv3_43_reconcile_repairs_dead_bytes_without_inline_reads() -> TestResult {
  let meta = CountingMetaStore::default();
  let drives: Vec<MemObjStore> = (0..3).map(|_| MemObjStore::new()).collect();
  let cfg = make_pool(&drives);
  let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;

  let pack_key = ObjKey::parse("gv3_43/pack")?;
  let needle_a = vec![0x41_u8; 500];
  let needle_b = vec![0x42_u8; 700];
  cluster
    .put_ec_packed_batch(
      &pack_key,
      1,
      &[(1, &needle_a), (2, &needle_b)],
      PutCond::if_absent(),
    )
    .await?;
  cluster.record_pack_stat_delta(0, -400);

  let inline_key = ObjKey::parse("gv3_43/inline")?;
  let inline_payload = vec![0x5A_u8; 12_000];
  cluster
    .put_inline(&inline_key, &inline_payload, PutCond::if_absent())
    .await?;
  cluster.flush_storage_stats().await?;
  assert_eq!(cluster.storage_stats().pack_live_bytes, 800);

  // Inject a drifted persisted aux snapshot while the live delta state is authoritative.
  tamper_aux_dead(&meta, 99_999).await?;
  tamper_pack_needle_bytes(&meta).await?;
  meta.reset();

  let reconciled = cluster
    .reconcile_storage_stats_paged(64, Duration::ZERO)
    .await?;
  assert_eq!(reconciled.pack_live_bytes, 800);
  assert_eq!(reconciled.live_obj_cnt, 1);
  assert_eq!(reconciled.logical_bytes, 12_000);
  assert_eq!(reconciled.stored_bytes, 12_000);
  assert_eq!(reconciled.physical_shard_bytes, 12_000);
  assert!(
    meta.obj_read_bytes.get() < inline_payload.len(),
    "reconcile must not read inline payload bytes"
  );

  drop(cluster);
  let reopened = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg]).await?;
  assert_eq!(reopened.storage_stats(), reconciled);
  assert_eq!(reopened.storage_stats().pack_live_bytes, 800);
  Ok(())
}
