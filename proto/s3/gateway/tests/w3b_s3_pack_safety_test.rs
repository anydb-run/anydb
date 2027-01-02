//! Regression tests for W3-B pack lifecycle, Undetermined fault safety, and grace invariants:
//! - `GV6_86`: Compaction `KvErr::Undetermined` preserves sealed target volume & ownership claim
//! - `GV6_90`: Dropped writer does not bypass the retired-pack grace window
//! - `GV6_104`: `arm_packed_intent` `KvErr::Undetermined` avoids double-free of needle `live_byte`
//! - `GV6_110`: `seal_pack_chunk` pre-armed intent survives `Undetermined` & refuses non-empty pack delete

mod common;
#[path = "common/gw_plane.rs"]
mod gw_plane;
#[path = "common/pack_intent.rs"]
mod pack_intent;
#[path = "os2_02_pack_e2e/pack_store.rs"]
mod pack_store;

use core::{cell::Cell, error::Error};
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_net::Shutdown;
use anydb_obj_s3::{
  PackCatalogRecord,
  key::{OBJ_CLEANUP_PENDING, OBJ_PACK_CATALOG, OBJ_PREFIX, OBJ_WRITE_INTENT, pack_catalog_key},
};
use anydb_s3_gateway::{
  S3ErrCode, S3GatewayCfg, S3Store, bind_s3_gateway, meta::WriteIntentRecord,
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use common::{send_signed, setup_tenant_owner};
use gw_plane::init_plane;
use hio::spawn_local;
use pack_intent::expire_retired_pack_intents;
use pack_store::PackMemObjStore;

async fn start_gw(
  kv: PackFaultKv,
  obj: PackMemObjStore,
) -> Result<(SocketAddr, String, Shutdown, hio::JoinHandle<()>), Box<dyn Error>> {
  let stop = Shutdown::new();
  let cfg = S3GatewayCfg {
    max_skew_secs: None,
    ..Default::default()
  };
  let bound = bind_s3_gateway("127.0.0.1:0".parse()?, kv, obj, cfg, stop.clone())?;
  let addr = bound.local_addr()?;
  let host = addr.to_string();
  let srv = spawn_local(async move {
    bound.serve().await.expect("serve");
  });
  Ok((addr, host, stop, srv))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FaultKind {
  CatalogUndeterminedRollback,
  CompactCommitUndeterminedRollback,
  IntentUndeterminedCommitted,
}

#[derive(Clone, Default)]
struct PackFaultKv {
  inner: MemKvStore,
  armed: Rc<Cell<Option<FaultKind>>>,
}

impl PackFaultKv {
  fn arm(&self, kind: FaultKind) {
    self.armed.set(Some(kind));
  }
}

struct PackFaultTxn {
  inner: MemKvTxn,
  armed: Rc<Cell<Option<FaultKind>>>,
  puts_catalog: bool,
  deletes_catalog: bool,
  puts_intent: bool,
}

macro_rules! fwd_fault_kv {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for PackFaultKv {
  type Txn = PackFaultTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fwd_fault_kv! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn write_batch(
    &self,
    f: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    let puts_catalog = items.iter().any(|it| {
      it.key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) && matches!(it.op, WriteOp::Put(_))
    });
    let deletes_catalog = items.iter().any(|it| {
      it.key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) && matches!(it.op, WriteOp::Delete)
    });
    let puts_intent = items.iter().any(|it| {
      it.key.starts_with(&[OBJ_PREFIX, OBJ_WRITE_INTENT]) && matches!(it.op, WriteOp::Put(_))
    });
    match self.armed.get() {
      Some(FaultKind::CatalogUndeterminedRollback) if puts_catalog && !deletes_catalog => {
        self.armed.set(None);
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::IntentUndeterminedCommitted) if puts_intent => {
        self.armed.set(None);
        self.inner.write_batch(f, items, dl).await?;
        return Err(KvErr::Undetermined);
      }
      _ => {}
    }
    self.inner.write_batch(f, items, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(PackFaultTxn {
      inner: self.inner.begin(dl).await?,
      armed: Rc::clone(&self.armed),
      puts_catalog: false,
      deletes_catalog: false,
      puts_intent: false,
    })
  }
}

impl CdcSource for PackFaultKv {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    dl: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, dl).await
  }
}

impl KvTxn for PackFaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fwd_fault_kv! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  async fn unlock_keys(&mut self, ks: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(ks).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.puts_catalog = true;
    } else if key.starts_with(&[OBJ_PREFIX, OBJ_WRITE_INTENT]) {
      self.puts_intent = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.puts_catalog = true;
    } else if key.starts_with(&[OBJ_PREFIX, OBJ_WRITE_INTENT]) {
      self.puts_intent = true;
    }
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.deletes_catalog = true;
    }
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.starts_with(&[OBJ_PREFIX, OBJ_PACK_CATALOG]) {
      self.deletes_catalog = true;
    }
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, dl).await
  }

  async fn commit(self, fence_li: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    match self.armed.get() {
      Some(FaultKind::CatalogUndeterminedRollback)
        if self.puts_catalog && !self.deletes_catalog =>
      {
        self.armed.set(None);
        self.inner.rollback().await?;
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::CompactCommitUndeterminedRollback)
        if self.puts_catalog && self.deletes_catalog =>
      {
        self.armed.set(None);
        self.inner.rollback().await?;
        return Err(KvErr::Undetermined);
      }
      Some(FaultKind::IntentUndeterminedCommitted) if self.puts_intent => {
        self.armed.set(None);
        self.inner.commit(fence_li, dl).await?;
        return Err(KvErr::Undetermined);
      }
      _ => {}
    }
    self.inner.commit(fence_li, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

fn pack_vol_key(pack_id: u64) -> ObjKey {
  ObjKey::parse(&format!("pack/{pack_id:016x}")).expect("pack obj key")
}

#[hio::test]
async fn gv6_90_104_110_retired_grace_and_undetermined_pack_safety() -> Result<(), Box<dyn Error>> {
  let kv = PackFaultKv::default();
  let obj = PackMemObjStore::default();
  let inner_kv = kv.inner.clone();

  // 1. GV6_110: Undetermined failure on seal_pack_chunk catalog commit retains retired_pack_intent
  //    and leaves the physical volume intact until explicit expired flush_retired_packs.
  let writer = S3Store::new(kv.clone(), obj.clone())?;
  kv.arm(FaultKind::CatalogUndeterminedRollback);
  let fail_seal = writer
    .submit_packed_needle(101, vec![0x11_u8; 20 * 1024])
    .await;
  assert!(fail_seal.is_err(), "Undetermined catalog commit must fail");

  let retired_rows = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 2],
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(
    retired_rows.len(),
    1,
    "pre-armed retired_pack_intent must survive Undetermined catalog write"
  );
  let rec: WriteIntentRecord = icode::decode(&retired_rows[0].val)?;
  let pack_vol = pack_vol_key(rec.coord.ver);
  assert!(
    obj.head(&pack_vol).await.is_ok(),
    "pack volume must not be deleted on Undetermined catalog outcome"
  );

  // GV6_90: dropping writer MUST NOT bypass the grace window before expiration.
  drop(writer);
  let peer = S3Store::new(kv.clone(), obj.clone())?;
  assert_eq!(peer.flush_retired_packs().await?, 0);
  assert!(obj.head(&pack_vol).await.is_ok());

  // GV6_110: if catalog still shows live_byte > 0, reclaim_empty_pack refuses deletion.
  let fake_cat = PackCatalogRecord {
    bucket_id: 0,
    pack_id: rec.coord.ver,
    live_byte: 4096,
    total_byte: 20_480,
    sealed: true,
  };
  let cat_key = pack_catalog_key(rec.coord.ver);
  let f = inner_kv.shard_fence(&cat_key)?;
  let mut t_cat = inner_kv.begin(None).await?;
  t_cat.put(cat_key.clone(), icode::encode(&fake_cat))?;
  t_cat.commit(&[f], None).await?;
  expire_retired_pack_intents(&inner_kv).await;
  let refuse = peer
    .flush_retired_packs()
    .await
    .expect_err("reclaim_empty_pack must refuse live_byte > 0 catalog");
  assert_eq!(refuse.code(), S3ErrCode::InternalError);
  assert!(obj.head(&pack_vol).await.is_ok());

  // Remove synthetic live catalog -> flush_retired_packs now deletes the truly empty volume.
  let mut t_del = inner_kv.begin(None).await?;
  t_del.delete(cat_key)?;
  t_del.commit(&[f], None).await?;
  assert!(peer.flush_retired_packs().await? >= 1);
  assert!(obj.head(&pack_vol).await.is_err());

  // 2. GV6_104: Undetermined arm_packed_intent on HTTP PUT skips immediate live_byte deduction.
  let plane = init_plane(inner_kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gvp", "gvp", b"gvp-sec").await;
  let (addr, host, stop, srv) = start_gw(kv.clone(), obj.clone()).await?;
  let creds = (ak.as_str(), sk.as_slice());
  assert_eq!(
    send_signed((addr, &host), "PUT", "/p-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  kv.arm(FaultKind::IntentUndeterminedCommitted);
  let put_u = send_signed(
    (addr, &host),
    "PUT",
    "/p-bkt/und.bin",
    creds,
    &[],
    &vec![0x5a_u8; 24 * 1024],
  )
  .await;
  assert!(
    put_u.status >= 500,
    "Undetermined intent must return 5xx, got {}",
    put_u.status
  );
  let cats = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG],
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG + 1],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(cats.len(), 1);
  let cat_after: PackCatalogRecord = icode::decode(&cats[0].val)?;
  assert_eq!(
    cat_after.live_byte,
    24 * 1024,
    "Undetermined write intent must not immediately decrement live_byte"
  );
  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}

#[hio::test]
async fn gv6_86_compaction_undetermined_retains_target_volume_and_claim()
-> Result<(), Box<dyn Error>> {
  let kv = PackFaultKv::default();
  let obj = PackMemObjStore::default();
  let inner_kv = kv.inner.clone();
  let plane = init_plane(inner_kv.clone()).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gvc", "gvc", b"gvc-sec").await;
  let (addr, host, stop, srv) = start_gw(kv.clone(), obj.clone()).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/c-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  for name in ["keep.bin", "drop1.bin", "drop2.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "PUT",
        &format!("/c-bkt/{name}"),
        creds,
        &[],
        &vec![0x77_u8; 32 * 1024],
      )
      .await
      .status,
      200
    );
  }
  for name in ["drop1.bin", "drop2.bin"] {
    assert_eq!(
      send_signed(
        (addr, &host),
        "DELETE",
        &format!("/c-bkt/{name}"),
        creds,
        &[],
        b"",
      )
      .await
      .status,
      204
    );
  }
  let cats = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG],
        vec![OBJ_PREFIX, OBJ_PACK_CATALOG + 1],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(cats.len(), 1);
  let old_cat: PackCatalogRecord = icode::decode(&cats[0].val)?;

  let compactor = S3Store::new(kv.clone(), obj.clone())?;
  let dels_before = obj.deletes.get();
  kv.arm(FaultKind::CompactCommitUndeterminedRollback);
  let res = compactor.compact_packed_volume_by_id(old_cat.pack_id).await;
  assert!(
    res.is_err(),
    "Undetermined compaction commit must surface error"
  );

  // GV6_86: target claim and new volume must NOT be discarded on Undetermined commit!
  let targets = inner_kv
    .scan(
      &KeyRange::forward(
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 3],
        vec![OBJ_PREFIX, OBJ_CLEANUP_PENDING, 4],
        16,
      ),
      None,
      None,
    )
    .await?;
  assert_eq!(
    targets.len(),
    1,
    "CompactTarget claim must remain intact across KvErr::Undetermined"
  );
  assert_eq!(
    obj.deletes.get(),
    dels_before,
    "target volume delete must not run on Undetermined"
  );

  // Live object keep.bin remains readable.
  let got = send_signed((addr, &host), "GET", "/c-bkt/keep.bin", creds, &[], b"").await;
  assert_eq!((got.status, got.body.len()), (200, 32 * 1024));

  stop.trigger();
  srv.await.expect("join srv");
  Ok(())
}
