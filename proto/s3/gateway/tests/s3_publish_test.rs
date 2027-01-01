//! A lost metadata commit reply must not revoke the object that the committed row names.

mod common;
#[path = "common/gw_base.rs"]
mod gw;

use core::{cell::Cell, time::Duration};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_obj_s3::{
  ObjectCurrentRecord, S3BucketAdapter,
  key::{
    OBJ_OBJECT_CURRENT, OBJ_PREFIX, cleanup_bucket_key, decode_cleanup_bucket_key,
    object_current_key,
  },
};
use anydb_s3_gateway::{
  S3Store,
  meta::{
    MultipartPartRecord, OBJ_BUCKET_CFG, OBJ_EXTRA_META, OBJ_MP_PART, ObjectExtraMeta,
    bucket_cfg_range, bucket_lifecycle_lock_key, cors_route_key, mp_part_key, parse_upload_id,
  },
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_tenant::EngineHub;
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use anydb_tenant::TenantPlane;
use common::{send_signed, setup_tenant_owner, xml_tag};
use gw::{assert_s3_err, init_plane, start_gateway_with_obj};
use hio::{
  sync::Notify,
  time::{sleep, timeout},
};

enum PublishFault {
  BeforeLock(Vec<u8>, Rc<Notify>, Rc<Notify>),
  Reject,
  Lost,
  Retry(Rc<Notify>, Rc<Notify>),
}

#[derive(Clone)]
struct PublishStore {
  inner: MemKvStore,
  fault: Rc<Cell<Option<PublishFault>>>,
}

struct PublishTxn {
  inner: MemKvTxn,
  fault: Rc<Cell<Option<PublishFault>>>,
  publishes: bool,
}

macro_rules! forward_read {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl CdcSource for PublishStore {
  forward_read! {
    poll_cdc(a: CdcCursor, l: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage>;
  }
}

impl KvStore for PublishStore {
  type Txn = PublishTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  forward_read! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], i: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(PublishTxn {
      inner: self.inner.begin(dl).await?,
      fault: Rc::clone(&self.fault),
      publishes: false,
    })
  }
}

impl KvTxn for PublishTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  forward_read! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    // Skip the global allocation, authorization and bucket transactions.
    self.publishes |= matches!(
      k.as_slice(),
      [
        OBJ_PREFIX,
        OBJ_OBJECT_CURRENT | OBJ_EXTRA_META | OBJ_MP_PART | OBJ_BUCKET_CFG,
        ..
      ]
    );
    self.publishes |= decode_cleanup_bucket_key(&k).is_some();
    self.inner.put(k, v)
  }

  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.publishes |= matches!(
      k.as_slice(),
      [
        OBJ_PREFIX,
        OBJ_OBJECT_CURRENT | OBJ_EXTRA_META | OBJ_MP_PART | OBJ_BUCKET_CFG,
        ..
      ]
    );
    self.publishes |= decode_cleanup_bucket_key(&k).is_some();
    self.inner.put_cond(k, v, cond)
  }

  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.publishes |= matches!(k.as_slice(), [OBJ_PREFIX, OBJ_BUCKET_CFG, ..]);
    self.inner.delete(k)
  }

  fn delete_cond(&mut self, k: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(k, cond)
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn lock_keys(
    &mut self,
    keys: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    match self.fault.take() {
      Some(PublishFault::BeforeLock(prefix, ready, resume))
        if keys.iter().any(|key| key.starts_with(&prefix)) =>
      {
        ready.notify_one();
        resume.notified().await;
      }
      other => self.fault.set(other),
    }
    self.inner.lock_keys(keys, mode, wait, dl).await
  }

  async fn unlock_keys(&mut self, keys: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(keys).await
  }

  async fn commit(self, f: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.publishes
      && let Some(err) = self.fault.take()
    {
      return match err {
        PublishFault::BeforeLock(..) => panic!("missing lifecycle lock"),
        PublishFault::Lost => {
          self.inner.commit(f, dl).await?;
          Err(KvErr::Undetermined)
        }
        PublishFault::Reject => {
          self.inner.rollback().await?;
          Err(KvErr::Internal("rejected".into()))
        }
        PublishFault::Retry(ready, resume) => {
          self.inner.rollback().await?;
          ready.notify_one();
          resume.notified().await;
          Err(KvErr::Conflict)
        }
      };
    }
    self.inner.commit(f, dl).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[path = "s3_publish/cleanup_multipart.rs"]
mod cleanup_multipart;
#[path = "s3_publish/object_quota.rs"]
mod object_quota;
