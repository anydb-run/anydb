use core::{cell::Cell, error::Error};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_obj_s3::key::{OBJ_OBJECT_CURRENT, OBJ_PREFIX};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};

use super::{
  common::{send_signed, setup_tenant_owner, xml_tag},
  gw_plane::init_plane,
  make_bytes,
  pack_store::PackMemObjStore,
  start_gateway,
};

#[derive(Clone)]
struct UndeterminedKvStore {
  inner: MemKvStore,
  arm_rollback_on_publish: Rc<Cell<bool>>,
}

impl UndeterminedKvStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      arm_rollback_on_publish: Rc::new(Cell::new(false)),
    }
  }

  fn arm_lost_rollback(&self) {
    self.arm_rollback_on_publish.set(true);
  }
}

struct UndeterminedKvTxn {
  inner: MemKvTxn,
  arm_rollback_on_publish: Rc<Cell<bool>>,
  publishes: bool,
}

fn is_current_publish_key(key: &[u8]) -> bool {
  key.len() >= 2 && key[0] == OBJ_PREFIX && key[1] == OBJ_OBJECT_CURRENT
}

macro_rules! fwd_async {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl CdcSource for UndeterminedKvStore {
  fwd_async! {
    poll_cdc(after: CdcCursor, limit: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage>;
  }
}

impl KvStore for UndeterminedKvStore {
  type Txn = UndeterminedKvTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fwd_async! {
    get(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(key: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(keys: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(range: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(fences: &[ShardFence], start: &[u8], end: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
    write_batch(fences: &[ShardFence], items: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(UndeterminedKvTxn {
      inner: self.inner.begin(dl).await?,
      arm_rollback_on_publish: Rc::clone(&self.arm_rollback_on_publish),
      publishes: false,
    })
  }
}

macro_rules! fwd_mut {
  ($($name:ident($key:ident: $key_ty:ty $(, $arg:ident: $ty:ty)*);)*) => {
    $(fn $name(&mut self, $key: $key_ty $(, $arg: $ty)*) -> KvResult<()> {
      self.publishes |= is_current_publish_key(&$key);
      self.inner.$name($key $(, $arg)*)
    })*
  };
}

impl KvTxn for UndeterminedKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fwd_async! {
    get(key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(keys: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(range: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(range: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  fwd_mut! {
    put(key: Vec<u8>, val: Vec<u8>);
    put_cond(key: Vec<u8>, val: Vec<u8>, cond: WriteCond);
    delete(key: Vec<u8>);
    delete_cond(key: Vec<u8>, cond: WriteCond);
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(keys, mode, wait, dl).await
  }

  async fn commit(self, fences: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.publishes && self.arm_rollback_on_publish.replace(false) {
      self.inner.rollback().await?;
      return Err(KvErr::Undetermined);
    }
    self.inner.commit(fences, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[hio::test]
async fn gv9_04_complete_multipart_undetermined_rollback_keeps_pending_mp_bound()
-> Result<(), Box<dyn Error>> {
  let inner_kv = MemKvStore::new();
  let fault_kv = UndeterminedKvStore::new(inner_kv.clone());
  let obj = PackMemObjStore::default();
  let plane = init_plane(inner_kv).await;
  let (_tid, _sess, ak, sk) = setup_tenant_owner(&plane, "gv904u", "gv904u", b"gv904u-sec").await;
  let (addr, host, stop, srv) = start_gateway(fault_kv.clone(), obj).await?;
  let creds = (ak.as_str(), sk.as_slice());

  assert_eq!(
    send_signed((addr, &host), "PUT", "/mp-und-bkt", creds, &[], b"")
      .await
      .status,
    200
  );
  let quota_xml = b"<QuotaConfiguration><MaxLogicalBytes>40000</MaxLogicalBytes><MaxObjectCount>10</MaxObjectCount></QuotaConfiguration>";
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/mp-und-bkt?quota",
      creds,
      &[],
      quota_xml
    )
    .await
    .status,
    200
  );

  // Seed 25,000B object so remaining logical quota is 15,000B.
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/mp-und-bkt/seed.bin",
      creds,
      &[],
      &make_bytes(1, 25_000),
    )
    .await
    .status,
    200
  );

  // Overwrite multipart upload on seed.bin uploads a 25,000B part (pending_mp_bytes = 25,000).
  let init = send_signed(
    (addr, &host),
    "POST",
    "/mp-und-bkt/seed.bin?uploads",
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let uid = xml_tag(init.body_str(), "UploadId").ok_or("uid")?;
  let part = send_signed(
    (addr, &host),
    "PUT",
    &format!("/mp-und-bkt/seed.bin?partNumber=1&uploadId={uid}"),
    creds,
    &[],
    &make_bytes(2, 25_000),
  )
  .await;
  assert_eq!(part.status, 200);
  let etag = part.header("etag").ok_or("part etag")?.to_owned();

  // CompleteMultipartUpload hits KvErr::Undetermined after rolling back in KV.
  // Because delta_bytes == 0 on equal-size overwrite, subtracting pending_mp_drop
  // prematurely would drop in-memory usage back to 25,000 and bypass reconciliation.
  fault_kv.arm_lost_rollback();
  let complete_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag></Part></CompleteMultipartUpload>"
  );
  let complete_resp = send_signed(
    (addr, &host),
    "POST",
    &format!("/mp-und-bkt/seed.bin?uploadId={uid}"),
    creds,
    &[],
    complete_xml.as_bytes(),
  )
  .await;
  assert!(
    complete_resp.status == 500 || complete_resp.status == 503,
    "expected 5xx on Undetermined commit, got {}",
    complete_resp.status
  );

  // Parts are still active in KV after rollback.
  let list_parts = send_signed(
    (addr, &host),
    "GET",
    &format!("/mp-und-bkt/seed.bin?uploadId={uid}"),
    creds,
    &[],
    b"",
  )
  .await;
  assert_eq!(list_parts.status, 200);

  // Writing 15,000B must be rejected (25,000 committed + 25,000 pending_mp + 15,000 > 40,000).
  let over = send_signed(
    (addr, &host),
    "PUT",
    "/mp-und-bkt/extra.bin",
    creds,
    &[],
    &make_bytes(3, 15_000),
  )
  .await;
  assert_eq!(over.status, 507);

  // Aborting the rolled-back upload releases pending_mp_bytes so 15,000B fits cleanly.
  assert_eq!(
    send_signed(
      (addr, &host),
      "DELETE",
      &format!("/mp-und-bkt/seed.bin?uploadId={uid}"),
      creds,
      &[],
      b"",
    )
    .await
    .status,
    204
  );
  assert_eq!(
    send_signed(
      (addr, &host),
      "PUT",
      "/mp-und-bkt/extra.bin",
      creds,
      &[],
      &make_bytes(3, 15_000),
    )
    .await
    .status,
    200
  );
  let usage = send_signed((addr, &host), "GET", "/mp-und-bkt?usage", creds, &[], b"").await;
  assert_eq!(usage.status, 200);
  assert_eq!(
    xml_tag(usage.body_str(), "LogicalBytes").as_deref(),
    Some("40000")
  );
  assert_eq!(
    xml_tag(usage.body_str(), "ObjectCount").as_deref(),
    Some("2")
  );

  stop.trigger();
  srv.await.map_err(|err| format!("{err:?}"))?;
  Ok(())
}
