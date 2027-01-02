//! Regression tests for `GV5_60`: pack compaction verifies live `BlobEntry` rows
//! with shared read locks instead of verbatim `BlobEntry` rewrites.

mod common;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::{cell::Cell, error::Error, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_BLOB_ENTRY, OBJ_PACK_CATALOG, OBJ_PREFIX, pack_catalog_range},
};
use anydb_s3_gateway::{S3GatewayCfg, S3Store, bind_s3_gateway};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn,
  LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use common::{send_signed, setup_tenant_owner};
use hio::{spawn_local, time::timeout};
use pack_store::PackMemObjStore;

#[derive(Default)]
struct CompactMeter {
  enabled: Cell<bool>,
  blob_entry_puts: Cell<u64>,
  blob_entry_shared_locks: Cell<u64>,
}

#[derive(Clone)]
struct MeterKv {
  inner: MemKvStore,
  meter: Rc<CompactMeter>,
}

impl MeterKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      meter: Rc::new(CompactMeter::default()),
    }
  }
}

struct MeterTxn {
  inner: MemKvTxn,
  meter: Rc<CompactMeter>,
}

impl KvTxn for MeterTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if self.meter.enabled.get() && key.starts_with(&[OBJ_PREFIX, OBJ_BLOB_ENTRY]) {
      self
        .meter
        .blob_entry_puts
        .set(self.meter.blob_entry_puts.get() + 1);
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if self.meter.enabled.get() && key.starts_with(&[OBJ_PREFIX, OBJ_BLOB_ENTRY]) {
      self
        .meter
        .blob_entry_puts
        .set(self.meter.blob_entry_puts.get() + 1);
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    if self.meter.enabled.get() && mode == LockMode::Shared {
      let blob_cnt = key_li
        .iter()
        .filter(|k| k.starts_with(&[OBJ_PREFIX, OBJ_BLOB_ENTRY]))
        .count() as u64;
      self
        .meter
        .blob_entry_shared_locks
        .set(self.meter.blob_entry_shared_locks.get() + blob_cnt);
    }
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for MeterKv {
  type Txn = MeterTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(MeterTxn {
      inner: self.inner.begin(deadline).await?,
      meter: Rc::clone(&self.meter),
    })
  }
}

impl CdcSource for MeterKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[hio::test]
async fn gv5_60_multibatch_compact_uses_shared_read_locks_without_rewriting_blob_entries()
-> Result<(), Box<dyn Error>> {
  let raw_kv = MemKvStore::new();
  let plane = anydb_tenant::TenantPlane::new(raw_kv.clone())?;
  plane
    .bootstrap_root(anydb_spi_type::EngineMask::ALL)
    .await?;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gv560", "gv560", b"secret-gv560").await;

  let kv = MeterKv::new(raw_kv.clone());
  let obj = PackMemObjStore::default();
  let stop = Shutdown::new();
  let bound = bind_s3_gateway(
    "127.0.0.1:0".parse()?,
    kv.clone(),
    obj.clone(),
    S3GatewayCfg {
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    },
    stop.clone(),
  )?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let creds = (ak.as_str(), sk.as_slice());

  const OBJ_LEN: usize = 20 * 1024;
  const TOTAL_OBJS: usize = 80;
  bound
    .store()
    .set_pack_batch_cfg(TOTAL_OBJS * (OBJ_LEN + 64), 5_000);
  let srv = spawn_local(async move { bound.serve().await });

  assert_eq!(
    send_signed((addr, &host), "PUT", "/bkt", creds, &[], b"")
      .await
      .status,
    200
  );

  let mut tasks = Vec::with_capacity(TOTAL_OBJS);
  for i in 0..TOTAL_OBJS {
    let body = vec![(i & 0xff) as u8; OBJ_LEN];
    let (ak_c, sk_c, host_c) = (ak.clone(), sk.clone(), host.clone());
    tasks.push(spawn_local(async move {
      assert_eq!(
        send_signed(
          (addr, &host_c),
          "PUT",
          &format!("/bkt/k-{i:02}.bin"),
          (&ak_c, &sk_c),
          &[],
          &body,
        )
        .await
        .status,
        200
      );
    }));
  }
  for t in tasks {
    t.await?;
  }

  let (cs, ce) = pack_catalog_range();
  let cats = kv.scan(&KeyRange::forward(cs, ce, 16), None, None).await?;
  assert_eq!(cats.len(), 1);
  let old_cat: PackCatalogRecord = icode::decode(&cats[0].val)?;
  assert!(old_cat.sealed);
  let old_pack_id = old_cat.pack_id;

  // Delete one object so the pack becomes compactable while remaining > 64 objects (2 batches).
  assert_eq!(
    send_signed((addr, &host), "DELETE", "/bkt/k-00.bin", creds, &[], b"")
      .await
      .status,
    204
  );

  kv.meter.enabled.set(true);
  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let new_pack_id = timeout(
    Duration::from_secs(10),
    compactor.compact_packed_volume_by_id(old_pack_id),
  )
  .await??
  .ok_or("expected compacted pack id")?;
  kv.meter.enabled.set(false);

  assert_ne!(new_pack_id, old_pack_id);
  assert_eq!(
    kv.meter.blob_entry_puts.get(),
    0,
    "compaction must not rewrite BlobEntry rows"
  );
  assert!(
    kv.meter.blob_entry_shared_locks.get() >= (TOTAL_OBJS - 1) as u64,
    "compaction must verify BlobEntry liveness via shared read locks"
  );

  let (cs2, ce2) = pack_catalog_range();
  let final_cats = kv
    .scan(&KeyRange::forward(cs2, ce2, 16), None, None)
    .await?;
  assert_eq!(final_cats.len(), 1);
  assert!(
    final_cats[0]
      .key
      .starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG])
  );
  let new_cat: PackCatalogRecord = icode::decode(&final_cats[0].val)?;
  assert!(new_cat.sealed);
  assert_eq!(new_cat.pack_id, new_pack_id);
  assert_eq!(new_cat.live_byte, ((TOTAL_OBJS - 1) * OBJ_LEN) as u64);

  let got = send_signed((addr, &host), "GET", "/bkt/k-79.bin", creds, &[], b"").await;
  assert_eq!(got.status, 200);
  assert_eq!(got.body.len(), OBJ_LEN);

  stop.trigger();
  timeout(Duration::from_secs(2), srv).await???;
  Ok(())
}
