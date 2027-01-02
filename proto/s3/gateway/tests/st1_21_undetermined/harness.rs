//! Shared fault-injecting KV store and gateway harness for ST1_21 reclamation tests.

use core::cell::Cell;
use std::{net::SocketAddr, rc::Rc};

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_s3::{
  ObjectCurrentRecord,
  key::{OBJ_OBJECT_CURRENT, OBJ_PREFIX, object_current_key},
};
use anydb_s3_gateway::{
  S3Store,
  meta::{
    MultipartPartRecord, OBJ_MP_PART, OBJ_WRITE_INTENT, ObjectExtraMeta, WriteIntentRecord,
    mp_part_key, parse_upload_id,
  },
};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{ListPageReq, ObjStore};
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs};
use hio::sync::Notify;

use crate::{
  common::{HttpResp, send_signed, setup_tenant_owner, xml_tag},
  gw::{init_plane, start_gateway_with_obj},
};

const PAYLOAD_BYTE: usize = 64 * 1024;
const SSEC_ALG: (&str, &str) = ("x-amz-server-side-encryption-customer-algorithm", "AES256");
const SSEC_KEY: (&str, &str) = (
  "x-amz-server-side-encryption-customer-key",
  "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=",
);
const SSEC_MD5: (&str, &str) = (
  "x-amz-server-side-encryption-customer-key-MD5",
  "SaaDheEjzuynJH8eW6AEpQ==",
);

pub(super) fn body(seed: u8) -> Vec<u8> {
  (0..PAYLOAD_BYTE)
    .map(|idx| seed.wrapping_add((idx % 251) as u8))
    .collect()
}

pub(super) fn ssec_hdrs() -> [(&'static str, &'static str); 3] {
  [SSEC_ALG, SSEC_KEY, SSEC_MD5]
}

pub(super) fn ssec_copy_hdrs(src: &str) -> Vec<(&str, &str)> {
  vec![("x-amz-copy-source", src), SSEC_ALG, SSEC_KEY, SSEC_MD5]
}

pub(super) fn complete_xml(etag: &str) -> String {
  format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{}</ETag></Part></CompleteMultipartUpload>",
    etag.trim_matches('"')
  )
}

fn is_intent_key(key: &[u8]) -> bool {
  key.len() >= 2 && key[0] == OBJ_PREFIX && key[1] == OBJ_WRITE_INTENT
}

fn is_publish_put(key: &[u8]) -> bool {
  matches!(key, [OBJ_PREFIX, OBJ_OBJECT_CURRENT | OBJ_MP_PART, ..])
}

/// One-shot publication faults.
pub(super) enum Fault {
  /// Commit lands, the reply is reported as an undetermined outcome.
  LostCommitted,
  /// Transaction rolls back, the outcome is reported as undetermined.
  LostRolledBack,
  /// Pauses lock acquisition for keys starting with the prefix.
  PauseLock {
    prefix: Vec<u8>,
    ready: Rc<Notify>,
    resume: Rc<Notify>,
  },
}

#[derive(Clone, Default)]
pub(super) struct IntentTrace {
  committed: Rc<Cell<bool>>,
  pub(super) ops: Rc<Cell<usize>>,
  pub(super) after_commit_ops: Rc<Cell<usize>>,
}

impl IntentTrace {
  fn note(&self, key: &[u8]) {
    if !is_intent_key(key) {
      return;
    }
    self.ops.set(self.ops.get() + 1);
    if self.committed.get() {
      self.after_commit_ops.set(self.after_commit_ops.get() + 1);
    }
  }

  fn mark_commit(&self) {
    self.committed.set(true);
    self.after_commit_ops.set(0);
  }

  pub(super) fn reset(&self) {
    self.committed.set(false);
    self.ops.set(0);
    self.after_commit_ops.set(0);
  }
}

/// KV wrapper injecting one publication fault and observing write-intent traffic.
#[derive(Clone)]
pub(super) struct FaultStore {
  pub(super) inner: MemKvStore,
  fault: Rc<Cell<Option<Fault>>>,
  pub(super) trace: IntentTrace,
}

pub(super) struct FaultTxn {
  inner: MemKvTxn,
  fault: Rc<Cell<Option<Fault>>>,
  trace: IntentTrace,
  publishes: bool,
}

macro_rules! forward_read {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl CdcSource for FaultStore {
  forward_read! {
    poll_cdc(a: CdcCursor, l: usize, dl: Option<DeadlineMs>) -> KvResult<CdcPage>;
  }
}

impl KvStore for FaultStore {
  type Txn = FaultTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.trace.note(key);
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.trace.note(key);
    self.inner.get_versioned(key, ts, dl).await
  }

  forward_read! {
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    for item in item_li {
      self.trace.note(&item.key);
    }
    self.inner.write_batch(fence_li, item_li, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultTxn {
      inner: self.inner.begin(dl).await?,
      fault: Rc::clone(&self.fault),
      trace: self.trace.clone(),
      publishes: false,
    })
  }
}

impl KvTxn for FaultTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.trace.note(key);
    self.inner.get(key, dl).await
  }

  forward_read! {
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  async fn unlock_keys(&mut self, ks: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(ks).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.trace.note(&key);
    self.publishes |= is_publish_put(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.trace.note(&key);
    self.publishes |= is_publish_put(&key);
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.trace.note(&key);
    self.publishes |= is_publish_put(&key);
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.trace.note(&key);
    self.publishes |= is_publish_put(&key);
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
    match self.fault.take() {
      Some(Fault::PauseLock {
        prefix,
        ready,
        resume,
      }) if key_li.iter().any(|key| key.starts_with(&prefix)) => {
        ready.notify_one();
        resume.notified().await;
      }
      other => self.fault.set(other),
    }
    self.inner.lock_keys(key_li, mode, wait, dl).await
  }

  async fn commit(self, fence_li: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    let publishes = self.publishes;
    let trace = self.trace.clone();
    if publishes && let Some(fault) = self.fault.take() {
      return match fault {
        Fault::LostCommitted => {
          self.inner.commit(fence_li, dl).await?;
          trace.mark_commit();
          Err(KvErr::Undetermined)
        }
        Fault::LostRolledBack => {
          self.inner.rollback().await?;
          Err(KvErr::Undetermined)
        }
        Fault::PauseLock { .. } => panic!("lock pause reached commit"),
      };
    }
    let res = self.inner.commit(fence_li, dl).await?;
    if publishes {
      trace.mark_commit();
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

pub(super) struct Env {
  pub(super) kv: FaultStore,
  pub(super) obj: MemObjStore,
  pub(super) sweep: S3Store<MemKvStore, MemObjStore>,
  addr: SocketAddr,
  host: String,
  stop: Shutdown,
  srv: Option<hio::JoinHandle<()>>,
  ak: String,
  sk: Vec<u8>,
  pub(super) bucket_id: u64,
}

impl Env {
  pub(super) async fn start(tenant: &str, bucket: &str) -> Self {
    let kv = FaultStore {
      inner: MemKvStore::new(),
      fault: Rc::default(),
      trace: IntentTrace::default(),
    };
    let obj = MemObjStore::new();
    let plane = init_plane(kv.inner.clone()).await;
    let (tid, _, ak, sk) = setup_tenant_owner(
      &plane,
      tenant,
      tenant,
      format!("{tenant}-secret").as_bytes(),
    )
    .await;
    let (addr, host, stop, srv) = start_gateway_with_obj(kv.clone(), obj.clone(), None).await;
    let sweep = S3Store::new(kv.inner.clone(), obj.clone()).expect("sweep store");
    let mut env = Self {
      kv,
      obj,
      sweep,
      addr,
      host,
      stop,
      srv: Some(srv),
      ak,
      sk,
      bucket_id: 0,
    };
    assert_eq!(
      env
        .call("PUT", &format!("/{bucket}"), &[], b"")
        .await
        .status,
      200
    );
    env.bucket_id = plane
      .resource_by_name(tid, "default", EngineId::S3.get(), bucket)
      .await
      .expect("lookup")
      .expect("bucket")
      .resource_id;
    env
  }

  fn creds(&self) -> (&str, &[u8]) {
    (self.ak.as_str(), self.sk.as_slice())
  }

  pub(super) fn arm(&self, fault: Fault) {
    self.kv.fault.set(Some(fault));
  }

  pub(super) fn fault_cleared(&self) -> bool {
    self.kv.fault.take().is_none()
  }

  pub(super) async fn call(
    &self,
    method: &str,
    target: &str,
    extra: &[(&str, &str)],
    body: &[u8],
  ) -> HttpResp {
    send_signed(
      (self.addr, &self.host),
      method,
      target,
      self.creds(),
      extra,
      body,
    )
    .await
  }

  pub(super) async fn sweeps(&self, rounds: usize) -> usize {
    let mut total = 0;
    for _ in 0..rounds {
      total += self
        .sweep
        .sweep_write_intents()
        .await
        .expect("sweep write intents");
    }
    total
  }

  pub(super) async fn restart(&mut self) {
    self.stop.trigger();
    if let Some(srv) = self.srv.take() {
      let _ = srv.await;
    }
    let (addr, host, stop, srv) =
      start_gateway_with_obj(self.kv.clone(), self.obj.clone(), None).await;
    self.addr = addr;
    self.host = host;
    self.stop = stop;
    self.srv = Some(srv);
  }

  pub(super) async fn init_part_upload(
    &self,
    path: &str,
    init_hdrs: &[(&str, &str)],
    copy_src: Option<&str>,
    payload: &[u8],
  ) -> (String, String) {
    let init = self
      .call("POST", &format!("{path}?uploads"), init_hdrs, b"")
      .await;
    assert_eq!(init.status, 200, "init {path}: {}", init.body_str());
    let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
    let part_target = format!("{path}?partNumber=1&uploadId={uid}");
    let part = match copy_src {
      Some(src) => {
        self
          .call("PUT", &part_target, &ssec_copy_hdrs(src), b"")
          .await
      }
      None => self.call("PUT", &part_target, &[], payload).await,
    };
    assert_eq!(part.status, 200, "part {path}: {}", part.body_str());
    let etag = part_etag(&self.kv.inner, self.bucket_id, &uid).await;
    (uid, etag)
  }

  pub(super) async fn complete_mp(&self, path: &str, uid: &str, etag: &str) -> HttpResp {
    let xml = complete_xml(etag);
    self
      .call(
        "POST",
        &format!("{path}?uploadId={uid}"),
        &[],
        xml.as_bytes(),
      )
      .await
  }

  pub(super) async fn init_assembled_part_upload(
    &self,
    path: &str,
    payloads: &[&[u8]],
  ) -> (String, Vec<String>) {
    let init = self
      .call("POST", &format!("{path}?uploads"), &[], b"")
      .await;
    assert_eq!(init.status, 200, "init {path}: {}", init.body_str());
    let uid = xml_tag(init.body_str(), "UploadId").expect("upload id");
    let mut etags = Vec::with_capacity(payloads.len());
    for (idx, payload) in payloads.iter().enumerate() {
      let pn = u32::try_from(idx + 1).expect("part num");
      let part_target = format!("{path}?partNumber={pn}&uploadId={uid}");
      let part = self.call("PUT", &part_target, &[], payload).await;
      assert_eq!(part.status, 200, "part {pn} {path}: {}", part.body_str());
      let etag = part_etag_num(&self.kv.inner, self.bucket_id, &uid, pn).await;
      etags.push(etag);
    }
    (uid, etags)
  }

  pub(super) async fn complete_mp_parts(
    &self,
    path: &str,
    uid: &str,
    etags: &[String],
  ) -> HttpResp {
    let mut xml = String::from("<CompleteMultipartUpload>");
    for (idx, etag) in etags.iter().enumerate() {
      let pn = idx + 1;
      xml.push_str(&format!(
        "<Part><PartNumber>{pn}</PartNumber><ETag>{}</ETag></Part>",
        etag.trim_matches('"')
      ));
    }
    xml.push_str("</CompleteMultipartUpload>");
    self
      .call(
        "POST",
        &format!("{path}?uploadId={uid}"),
        &[],
        xml.as_bytes(),
      )
      .await
  }

  pub(super) async fn shutdown(mut self) {
    self.stop.trigger();
    if let Some(srv) = self.srv.take() {
      let _ = srv.await;
    }
  }
}

pub(super) async fn blob_li(obj: &MemObjStore) -> Vec<String> {
  let mut out: Vec<String> = obj
    .list_page(&ListPageReq::prefix("", 1024))
    .await
    .expect("list blobs")
    .item_li
    .iter()
    .map(|meta| meta.key.as_str().to_owned())
    .collect();
  out.sort_unstable();
  out
}

pub(super) async fn intent_li(kv: &MemKvStore) -> Vec<WriteIntentRecord> {
  let start = vec![OBJ_PREFIX, OBJ_WRITE_INTENT];
  let end = vec![OBJ_PREFIX, OBJ_WRITE_INTENT + 1];
  kv.scan(&KeyRange::forward(start, end, 256), None, None)
    .await
    .expect("scan intents")
    .into_iter()
    .map(|pair| icode::decode::<WriteIntentRecord>(&pair.val).expect("decode intent"))
    .collect()
}

pub(super) async fn object_blob_key(kv: &MemKvStore, bucket_id: u64, key: &str) -> String {
  let raw = kv
    .get(&object_current_key(bucket_id, key), None, None)
    .await
    .expect("kv get")
    .expect("object current record");
  let cur: ObjectCurrentRecord = icode::decode(&raw).expect("decode current record");
  let extra: ObjectExtraMeta = icode::decode(&cur.http_meta_raw).expect("decode inline extra");
  extra
    .blob_coord
    .or_else(|| {
      extra
        .part_manifest()
        .and_then(|manifest| manifest.parts.first().and_then(|part| part.blob_coord))
    })
    .expect("out-of-line coord")
    .to_obj_key()
    .expect("object key")
    .as_str()
    .to_owned()
}

pub(super) async fn part_blob_key(
  kv: &MemKvStore,
  bucket_id: u64,
  upload_id: &str,
  part: u32,
) -> String {
  let uid = parse_upload_id(upload_id).expect("upload id");
  let raw = kv
    .get(&mp_part_key(bucket_id, uid, part), None, None)
    .await
    .expect("kv get")
    .expect("part row");
  let rec: MultipartPartRecord = icode::decode(&raw).expect("decode part");
  rec
    .blob_coord
    .expect("out-of-line part coord")
    .to_obj_key()
    .expect("part key")
    .as_str()
    .to_owned()
}

pub(super) async fn part_etag_num(
  kv: &MemKvStore,
  bucket_id: u64,
  upload_id: &str,
  part: u32,
) -> String {
  let uid = parse_upload_id(upload_id).expect("upload id");
  let raw = kv
    .get(&mp_part_key(bucket_id, uid, part), None, None)
    .await
    .expect("kv get")
    .expect("part row");
  let rec: MultipartPartRecord = icode::decode(&raw).expect("decode part");
  rec.etag_str()
}

pub(super) async fn part_etag(kv: &MemKvStore, bucket_id: u64, upload_id: &str) -> String {
  part_etag_num(kv, bucket_id, upload_id, 1).await
}
