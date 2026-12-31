//! `GV3_16` aborted packed needle release retry and durable marker regression tests.

use core::{
  error::Error,
  future::Future,
  task::{Context, Poll, Waker},
};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PREFIX, pack_catalog_key},
};
use anydb_s3_gateway::{PackSubmitResult, S3Store};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use hio::{spawn_local, yield_now};

use super::gv2_02_support::{GateKvStore, PackTestObj};

const REL_KIND: u8 = 4;
const REL_MARKER_KEY_LEN: usize = 3 + 8 + 8 + 8 + 8;
const RELEASE_MARKER_SCAN_LIMIT: usize = 20_000;

async fn write_row<K: KvStore>(kv: &K, key: Vec<u8>, val: Vec<u8>) -> Result<(), Box<dyn Error>> {
  let fence = kv.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  kv.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

async fn list_release_markers<K: KvStore>(kv: &K) -> Result<Vec<Vec<u8>>, Box<dyn Error>> {
  let start = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, REL_KIND];
  let end = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, REL_KIND + 1];
  let pairs = kv
    .scan(
      &KeyRange::forward(start, end, RELEASE_MARKER_SCAN_LIMIT),
      None,
      None,
    )
    .await?;
  Ok(pairs.into_iter().map(|pair| pair.key).collect())
}

async fn load_catalog<K: KvStore>(
  kv: &K,
  pack_id: u64,
) -> Result<Option<PackCatalogRecord>, Box<dyn Error>> {
  let Some(raw) = kv.get(&pack_catalog_key(pack_id), None, None).await? else {
    return Ok(None);
  };
  Ok(Some(icode::decode(&raw)?))
}

#[hio::test]
async fn gv3_16_failed_release_persists_marker_then_restart_recovers() -> Result<(), Box<dyn Error>>
{
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let store = S3Store::new(kv.clone(), obj.clone())?;
  let pack_id = 77_u64;
  let needle_len = 4096_u64;
  let cat = PackCatalogRecord {
    bucket_id: 0,
    pack_id,
    total_byte: needle_len * 2,
    live_byte: needle_len * 2,
    sealed: true,
  };
  write_row(&kv, pack_catalog_key(pack_id), icode::encode(&cat)).await?;
  assert!(list_release_markers(&kv).await?.is_empty());

  kv.arm_begin_failures((0..8).map(|idx| {
    if idx % 2 == 0 {
      KvErr::Conflict
    } else {
      KvErr::Unavailable("transient".into())
    }
  }));

  store
    .release_packed_needle(Some((pack_id, needle_len)))
    .await;
  assert_eq!(store.aborted_pack_release_pending_len(), 1);
  let after_fail = load_catalog(&kv, pack_id)
    .await?
    .ok_or("catalog must remain")?;
  assert_eq!(after_fail.live_byte, needle_len * 2);

  let markers = list_release_markers(&kv).await?;
  assert_eq!(markers.len(), 1, "failure must persist one cleanup marker");
  let marker_key = markers.first().ok_or("marker must exist")?;
  assert_eq!(
    marker_key.len(),
    REL_MARKER_KEY_LEN,
    "marker key must embed writer id alongside pack id and length"
  );
  let marker_start = marker_key.get(3..19).ok_or("marker key too short")?;
  assert_eq!(
    marker_start.get(..8).ok_or("pack id slice")?,
    pack_id.to_be_bytes().as_slice()
  );
  assert_eq!(
    marker_start.get(8..16).ok_or("len slice")?,
    needle_len.to_be_bytes().as_slice()
  );

  drop(store);

  let restarted = S3Store::new(kv.clone(), obj)?;
  let remaining = restarted.flush_aborted_pack_releases().await;
  assert_eq!(remaining, 0, "restart must drain recovered markers");
  assert_eq!(restarted.aborted_pack_release_pending_len(), 0);
  let after_restart = load_catalog(&kv, pack_id)
    .await?
    .ok_or("catalog must remain")?;
  assert_eq!(after_restart.live_byte, needle_len);
  assert!(list_release_markers(&kv).await?.is_empty());
  assert_eq!(restarted.flush_aborted_pack_releases().await, 0);
  Ok(())
}

#[hio::test]
async fn gv3_16_equal_block_release_keeps_other_queued_waiter() -> Result<(), Box<dyn Error>> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = PackTestObj::default();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let store = Rc::new(S3Store::new(kv.clone(), obj)?);
  store.set_pack_batch_cfg(64 * 1024, 200);

  let needle_len = 4096_usize;
  let leader_store = Rc::clone(&store);
  let leader = spawn_local(async move {
    match leader_store
      .submit_packed_needle(101, vec![0x11_u8; needle_len])
      .await
    {
      Ok(PackSubmitResult::Packed { pack_id, len, .. }) => Ok((pack_id, len)),
      Ok(other) => Err(format!("expected packed outcome, got {other:?}")),
      Err(err) => Err(format!("pack submit failed: {}", err.code())),
    }
  });
  yield_now().await;

  // A second waiter of the same pack and block size that is never polled again.
  let waiter_store = Rc::clone(&store);
  let mut dropped = Box::pin(async move {
    waiter_store
      .submit_packed_needle(102, vec![0x22_u8; needle_len])
      .await
  });
  let mut cx = Context::from_waker(Waker::noop());
  assert!(
    matches!(dropped.as_mut().poll(&mut cx), Poll::Pending),
    "waiter must stay pending while the leader coalesces"
  );

  let (pack_id, len) = leader.await??;
  assert_eq!(len as usize, needle_len);
  drop(dropped);
  assert_eq!(store.aborted_pack_release_pending_len(), 1);

  // Releasing one aborted block must not consume the dropped waiter entry.
  store
    .release_packed_needle(Some((pack_id, u64::from(len))))
    .await;
  assert_eq!(
    store.aborted_pack_release_pending_len(),
    1,
    "successful release must keep the other request entry queued"
  );
  let after_release = load_catalog(&kv, pack_id)
    .await?
    .ok_or("catalog must remain")?;
  assert_eq!(after_release.live_byte, needle_len as u64);

  assert_eq!(store.flush_aborted_pack_releases().await, 0);
  assert_eq!(store.aborted_pack_release_pending_len(), 0);
  assert!(
    load_catalog(&kv, pack_id).await?.is_none(),
    "flushing the kept entry must drop the fully released pack catalog"
  );
  Ok(())
}

#[hio::test]
async fn gv4_12_paged_release_marker_recovery_drains_all_pages() -> Result<(), Box<dyn Error>> {
  let kv = GateKvStore::new(MemKvStore::new());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let store = S3Store::new(kv.clone(), obj)?;
  const PACK_CNT: u64 = 100;
  const PER_PACK: u64 = 100;
  const NEEDLE_LEN: u64 = 1024;
  for pack_off in 0..PACK_CNT {
    let pack_id = 1000 + pack_off;
    let cat = PackCatalogRecord {
      bucket_id: 0,
      pack_id,
      total_byte: (PER_PACK + 1) * NEEDLE_LEN,
      live_byte: (PER_PACK + 1) * NEEDLE_LEN,
      sealed: true,
    };
    write_row(&kv, pack_catalog_key(pack_id), icode::encode(&cat)).await?;
    for seq in 0..PER_PACK {
      let mut key = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, REL_KIND];
      key.extend_from_slice(&pack_id.to_be_bytes());
      key.extend_from_slice(&NEEDLE_LEN.to_be_bytes());
      key.extend_from_slice(&1_u64.to_be_bytes());
      key.extend_from_slice(&seq.to_be_bytes());
      write_row(&kv, key, vec![1]).await?;
    }
  }
  assert_eq!(
    list_release_markers(&kv).await?.len(),
    (PACK_CNT * PER_PACK) as usize
  );

  let mut rounds = 0usize;
  while !list_release_markers(&kv).await?.is_empty() {
    assert!(rounds < 8, "paged recovery must finish in bounded rounds");
    assert_eq!(store.flush_aborted_pack_releases().await, 0);
    rounds += 1;
  }
  assert_eq!(rounds, 3, "10000 markers need three 4096-marker pages");
  assert!(list_release_markers(&kv).await?.is_empty());
  for pack_off in 0..PACK_CNT {
    let pack_id = 1000 + pack_off;
    let cat = load_catalog(&kv, pack_id)
      .await?
      .ok_or("catalog must remain")?;
    assert_eq!(
      cat.live_byte, NEEDLE_LEN,
      "pack {pack_id} must release every recovered marker"
    );
  }
  assert_eq!(store.flush_aborted_pack_releases().await, 0);
  assert_eq!(store.aborted_pack_release_pending_len(), 0);
  Ok(())
}

/// KV wrapper that emits every aborted-release marker pair twice, so one recovery
/// page carries both fresh and duplicate markers through the public store interface.
#[derive(Clone, Default)]
struct DupScanKvStore {
  inner: MemKvStore,
}

impl KvStore for DupScanKvStore {
  type Txn = <MemKvStore as KvStore>::Txn;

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
    let pairs = self.inner.scan(range, read_ts, deadline).await?;
    if !range
      .start
      .starts_with(&[OBJ_PREFIX, OBJ_CLEANUP_PENDING, REL_KIND])
    {
      return Ok(pairs);
    }
    let mut duped = Vec::with_capacity(pairs.len() * 2);
    for pair in pairs {
      duped.push(pair.clone());
      duped.push(pair);
    }
    Ok(duped)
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
    self.inner.begin(deadline).await
  }
}

impl CdcSource for DupScanKvStore {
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
async fn gv4_12_recovered_release_dedupe_scales_linearly() -> Result<(), Box<dyn Error>> {
  let base = MemKvStore::new();
  let kv = DupScanKvStore {
    inner: base.clone(),
  };
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone())?;
  plane.bootstrap_root(EngineMask::ALL).await?;
  let store = S3Store::new(kv.clone(), obj)?;
  const PACK_CNT: u64 = 100;
  const PER_PACK: u64 = 100;
  const NEEDLE_LEN: u64 = 1024;
  for pack_off in 0..PACK_CNT {
    let pack_id = 2000 + pack_off;
    let cat = PackCatalogRecord {
      bucket_id: 0,
      pack_id,
      total_byte: (PER_PACK + 1) * NEEDLE_LEN,
      live_byte: (PER_PACK + 1) * NEEDLE_LEN,
      sealed: true,
    };
    write_row(&base, pack_catalog_key(pack_id), icode::encode(&cat)).await?;
    for seq in 0..PER_PACK {
      let mut key = vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, REL_KIND];
      key.extend_from_slice(&pack_id.to_be_bytes());
      key.extend_from_slice(&NEEDLE_LEN.to_be_bytes());
      key.extend_from_slice(&1_u64.to_be_bytes());
      key.extend_from_slice(&seq.to_be_bytes());
      write_row(&base, key, vec![1]).await?;
    }
  }
  assert_eq!(
    list_release_markers(&base).await?.len(),
    (PACK_CNT * PER_PACK) as usize
  );

  // Each recovery page scans duplicates of every marker, so the whole run covers
  // 10000 first-enqueued markers plus 10000 duplicate markers.
  let started = Instant::now();
  let mut rounds = 0usize;
  while !list_release_markers(&base).await?.is_empty() {
    assert!(
      rounds < 8,
      "linear dedupe recovery must finish in bounded rounds"
    );
    let round_start = Instant::now();
    assert_eq!(store.flush_aborted_pack_releases().await, 0);
    let round_elapsed = round_start.elapsed();
    assert!(
      round_elapsed < Duration::from_secs(2),
      "recovery round {rounds} with duplicate markers took {round_elapsed:?}, expected linear dedupe"
    );
    rounds += 1;
  }
  let total = started.elapsed();
  assert!(
    total < Duration::from_secs(6),
    "recovering 10000 unique plus 10000 duplicate markers took {total:?}, expected linear dedupe"
  );
  assert_eq!(
    rounds, 3,
    "20000 duplicated markers need three 4096-marker pages"
  );
  assert!(list_release_markers(&base).await?.is_empty());
  for pack_off in 0..PACK_CNT {
    let pack_id = 2000 + pack_off;
    let cat = load_catalog(&base, pack_id)
      .await?
      .ok_or("catalog must remain")?;
    assert_eq!(
      cat.live_byte, NEEDLE_LEN,
      "pack {pack_id} must release every marker exactly once"
    );
  }
  assert_eq!(store.flush_aborted_pack_releases().await, 0);
  assert_eq!(store.aborted_pack_release_pending_len(), 0);
  Ok(())
}
