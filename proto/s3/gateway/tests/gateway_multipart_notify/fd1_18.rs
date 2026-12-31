//! End-to-end regression tests for `FD1_18`: exact S3 notification dispatch by object operation.

use core::{cell::Cell, net::SocketAddr};
use std::rc::Rc;

use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::TriggerRuleRecord;
use anydb_s3_gateway::checksum::base64_encode;
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, EngineMask, Epoch, HlcTs, KeyspaceId, RowScratch, TenantId};
use anydb_tenant::TenantPlane;
use aws_sigv4::sign_post_policy;
use ihash::{HashSet, HashSetExt};

use crate::{
  common::{HttpResp, send_raw_http, send_signed},
  notify_support::{
    OutboxRow, TenantUser, outbox_rows, put_bucket_ok, put_notify_ok, put_object_ok, setup_user,
    start_gateway,
  },
};

const POST_BOUNDARY: &str = "----AnyDbFd118PostBoundary";

#[derive(Clone)]
struct AbortCommitStore {
  inner: MemKvStore,
  abort_next: Rc<Cell<bool>>,
}

impl AbortCommitStore {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      abort_next: Rc::new(Cell::new(false)),
    }
  }

  fn arm_abort_next_commit(&self) {
    self.abort_next.set(true);
  }
}

struct AbortCommitTxn {
  inner: MemKvTxn,
  abort_next: Rc<Cell<bool>>,
  has_outbox_write: bool,
}

fn is_outbox_key(key: &[u8]) -> bool {
  let table_bytes = sys_table_id::OUTBOX.get().to_be_bytes();
  key.get(..2) == Some(&[b's', 8][..])
    && key.get(10..10 + table_bytes.len()) == Some(&table_bytes[..])
}

macro_rules! forward_abort_txn_read {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvTxn for AbortCommitTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  forward_abort_txn_read! {
    get(k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    batch_get(ks: &[&[u8]], dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.has_outbox_write |= is_outbox_key(&key);
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.has_outbox_write |= is_outbox_key(&key);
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
    if self.has_outbox_write && self.abort_next.get() {
      self.abort_next.set(false);
      let _ = self.inner.rollback().await;
      return Err(KvErr::Internal(Box::from("injected pre-commit abort")));
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

macro_rules! forward_abort_store {
  ($($name:ident($($arg:ident: $ty:ty),*) -> $ret:ty;)*) => {
    $(async fn $name(&self, $($arg: $ty),*) -> $ret { self.inner.$name($($arg),*).await })*
  };
}

impl KvStore for AbortCommitStore {
  type Txn = AbortCommitTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  forward_abort_store! {
    get(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>>;
    get_versioned(k: &[u8], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Option<VersionedVal>>;
    batch_get(ks: &[&[u8]], ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<Option<Vec<u8>>>>;
    scan(r: &KeyRange, ts: Option<HlcTs>, dl: Option<DeadlineMs>) -> KvResult<Vec<KvPair>>;
    scan_into(r: &KeyRange, ts: Option<HlcTs>, out: &mut KvBatch, dl: Option<DeadlineMs>) -> KvResult<ScanStatus>;
    write_batch(f: &[ShardFence], items: &[WriteItem], dl: Option<DeadlineMs>) -> KvResult<HlcTs>;
    delete_range(f: &[ShardFence], s: &[u8], e: &[u8], dl: Option<DeadlineMs>) -> KvResult<u64>;
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(AbortCommitTxn {
      inner: self.inner.begin(deadline).await?,
      abort_next: Rc::clone(&self.abort_next),
      has_outbox_write: false,
    })
  }
}

impl CdcSource for AbortCommitStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

async fn tenant_rules(kv: &MemKvStore, tid: TenantId) -> Vec<TriggerRuleRecord> {
  let mut prefix = Vec::with_capacity(18);
  prefix.push(b's');
  prefix.push(8);
  prefix.extend_from_slice(&tid.get().to_be_bytes());
  prefix.extend_from_slice(&TriggerRuleRecord::TABLE.get().to_be_bytes());
  let row_tag_pos = prefix.len();
  let end = ordkey::prefix_end(&prefix).expect("rule prefix end");
  let pairs = kv
    .scan(&KeyRange::forward(prefix, end, 512), None, None)
    .await
    .expect("scan trigger rules");
  let mut scratch = RowScratch::new();
  let mut out = Vec::new();
  for pair in pairs {
    let aad = RowKeyAad::new(KeyspaceId::default(), &pair.key);
    if pair.key.get(row_tag_pos) == Some(&b'r')
      && let Ok(decoded) = SpiRowCodec.decode_row_with_aad(&[], &pair.val, &[], &mut scratch, aad)
      && let Ok(rule) = TriggerRuleRecord::decode(&decoded)
    {
      out.push(rule);
    }
  }
  out
}

/// Snapshot of the outbox row keys that existed before an operation.
type OutboxKeySet = HashSet<Vec<u8>>;

/// Captures the raw row keys of an outbox snapshot for set-difference delta detection.
fn outbox_key_set(rows: &[OutboxRow]) -> OutboxKeySet {
  let mut keys: OutboxKeySet = HashSet::with_capacity(rows.len());
  for row in rows {
    keys.insert(row.key.clone());
  }
  keys
}

/// Returns the rows whose key is absent from the pre-operation snapshot.
///
/// Outbox primary keys are `(next_attempt_ms, event_id)` and therefore hash-ordered, so a row
/// staged in the same millisecond may sort before pre-existing rows. Differencing on row keys
/// instead of a slice offset keeps the delta independent of row order.
fn new_rows<'a>(rows: &'a [OutboxRow], seen: &OutboxKeySet) -> Vec<&'a OutboxRow> {
  let mut matched = 0usize;
  let delta: Vec<&OutboxRow> = rows
    .iter()
    .filter(|row| {
      if seen.contains(&row.key) {
        matched += 1;
        false
      } else {
        true
      }
    })
    .collect();
  assert_eq!(matched, seen.len(), "outbox snapshot rows disappeared");
  delta
}

fn xml_tag(body: &str, tag: &str) -> String {
  let open = format!("<{tag}>");
  let close = format!("</{tag}>");
  let start = body.find(&open).expect("open tag") + open.len();
  let end = body[start..].find(&close).expect("close tag") + start;
  body[start..end].to_owned()
}

async fn send_post_object(
  addr: SocketAddr,
  host: &str,
  bucket: &str,
  key: &str,
  user: &TenantUser,
  file_body: &[u8],
) -> HttpResp {
  let amz_date = "20261226T000000Z";
  let date = "20261226";
  let cred_scope = format!("{}/{date}/us-east-1/s3/aws4_request", user.ak);
  let policy = format!(
    "{{\"expiration\":\"2099-12-31T23:59:59+00:00\",\"conditions\":[\
      {{\"bucket\":\"{bucket}\"}},\
      [\"eq\",\"$key\",\"{key}\"],\
      [\"eq\",\"$Content-Type\",\"text/plain\"],\
      [\"eq\",\"$x-amz-algorithm\",\"AWS4-HMAC-SHA256\"],\
      [\"eq\",\"$x-amz-credential\",\"{cred_scope}\"],\
      [\"eq\",\"$x-amz-date\",\"{amz_date}\"]\
    ]}}"
  );
  let pol_b64 = base64_encode(policy.as_bytes());
  let sig = sign_post_policy(&user.sk, date, "us-east-1", "s3", &pol_b64);
  let fields = [
    ("key", key),
    ("x-amz-algorithm", "AWS4-HMAC-SHA256"),
    ("x-amz-credential", cred_scope.as_str()),
    ("x-amz-date", amz_date),
    ("Policy", pol_b64.as_str()),
    ("X-Amz-Signature", sig.as_str()),
  ];
  let mut body = Vec::new();
  for (name, val) in fields {
    body.extend_from_slice(format!("--{POST_BOUNDARY}\r\n").as_bytes());
    body.extend_from_slice(
      format!("Content-Disposition: form-data; name=\"{name}\"\r\n\r\n{val}\r\n").as_bytes(),
    );
  }
  body.extend_from_slice(format!("--{POST_BOUNDARY}\r\n").as_bytes());
  body.extend_from_slice(
    b"Content-Disposition: form-data; name=\"file\"; filename=\"upload.txt\"\r\nContent-Type: text/plain\r\n\r\n",
  );
  body.extend_from_slice(file_body);
  body.extend_from_slice(format!("\r\n--{POST_BOUNDARY}--\r\n").as_bytes());

  let head = format!(
    "POST /{bucket} HTTP/1.1\r\nHost: {host}\r\nContent-Type: multipart/form-data; boundary={POST_BOUNDARY}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let mut wire = head.into_bytes();
  wire.extend_from_slice(&body);
  send_raw_http(addr, &wire, false).await
}

fn rule_id_for(rules: &[TriggerRuleRecord], kind_suffix: &str, target_path: &str) -> u64 {
  let needle = format!("#{kind_suffix}");
  rules
    .iter()
    .find(|r| r.target_path == target_path && r.source_prefix.ends_with(&needle))
    .unwrap_or_else(|| panic!("missing rule for {needle} -> {target_path}"))
    .rule_id
}

#[hio::test]
async fn fd1_18_distinguishes_all_s3_operations_wildcards_and_rollbacks() {
  let raw_kv = MemKvStore::new();
  let kv = AbortCommitStore::new(raw_kv.clone());
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(raw_kv.clone()).expect("plane");
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let user = setup_user(&plane, "fd1-18-user", "fd118", b"fd118-secret").await;
  let (addr, host, stop, srv) = start_gateway(kv.clone(), obj).await;

  // Seed source object outside notification bucket so only target operations emit events.
  put_bucket_ok(addr, &host, "src-bkt", &user).await;
  put_object_ok(addr, &host, "src-bkt", "seed.bin", &user, b"seed-payload").await;
  put_bucket_ok(addr, &host, "evt-bkt", &user).await;

  // 1. Copy-only subscription must ignore PUT and match only Copy with derived rule_id.
  let copy_only_xml = "<NotificationConfiguration>\
    <CloudFunctionConfiguration><Id>cp</Id>\
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
    <Event>s3:ObjectCreated:Copy</Event><CloudFunction>/ops/copy</CloudFunction>\
    </CloudFunctionConfiguration></NotificationConfiguration>";
  put_notify_ok(addr, &host, "evt-bkt", &user, copy_only_xml).await;
  let cp_rules = tenant_rules(&raw_kv, user.tenant_id).await;
  assert_eq!(cp_rules.len(), 1);
  let copy_rule_id = rule_id_for(&cp_rules, "copy", "ops/copy");
  let mut baseline = outbox_key_set(&outbox_rows(&raw_kv, user.tenant_id).await);

  put_object_ok(addr, &host, "evt-bkt", "data/put-a.bin", &user, b"alpha").await;
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert!(
    new_rows(&rows, &baseline).is_empty(),
    "PUT must not trigger Copy subscription"
  );

  let copy_resp = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt/data/copied.bin",
    user.creds(),
    &[("x-amz-copy-source", "/src-bkt/seed.bin")],
    b"",
  )
  .await;
  assert_eq!(copy_resp.status, 200);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 1);
  assert_eq!(delta[0].rule_id, copy_rule_id);
  assert_eq!(delta[0].source_path, "s3/evt-bkt/data/copied.bin");
  assert_eq!(delta[0].event_kind, "copy");
  assert_eq!(delta[0].target_path, "ops/copy");
  assert_ne!(delta[0].trace_id, 0);
  baseline = outbox_key_set(&rows);

  // 2. Reverse control: Put-only subscription must match PUT and ignore Copy.
  let put_only_xml = "<NotificationConfiguration>\
    <CloudFunctionConfiguration><Id>pt</Id>\
    <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
    <Event>s3:ObjectCreated:Put</Event><CloudFunction>/ops/put</CloudFunction>\
    </CloudFunctionConfiguration></NotificationConfiguration>";
  put_notify_ok(addr, &host, "evt-bkt", &user, put_only_xml).await;
  let pt_rules = tenant_rules(&raw_kv, user.tenant_id).await;
  assert_eq!(pt_rules.len(), 1);
  let put_rule_id = rule_id_for(&pt_rules, "put", "ops/put");

  put_object_ok(addr, &host, "evt-bkt", "data/put-b.bin", &user, b"beta").await;
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 1);
  assert_eq!(delta[0].rule_id, put_rule_id);
  assert_eq!(delta[0].event_kind, "put");
  assert_eq!(delta[0].target_path, "ops/put");
  baseline = outbox_key_set(&rows);

  let copy_ignored = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt/data/copy-ignored.bin",
    user.creds(),
    &[("x-amz-copy-source", "/src-bkt/seed.bin")],
    b"",
  )
  .await;
  assert_eq!(copy_ignored.status, 200);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert!(
    new_rows(&rows, &baseline).is_empty(),
    "Copy must not trigger Put subscription"
  );

  // 3. Enable versioning and test Post, CompleteMultipartUpload, DeleteMarkerCreated vs Delete,
  //    overlapping wildcard deduplication, pre-commit abort zero events, and rule reload.
  let ver_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
  let ver_resp = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt?versioning",
    user.creds(),
    &[],
    ver_xml,
  )
  .await;
  assert_eq!(ver_resp.status, 200);

  let full_xml = "<NotificationConfiguration>\
    <CloudFunctionConfiguration><Id>all-c</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectCreated:*</Event><Event>s3:ObjectCreated:Put</Event>\
      <CloudFunction>/ops/all-created</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>post</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectCreated:Post</Event><CloudFunction>/ops/post-only</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>mp</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectCreated:CompleteMultipartUpload</Event><CloudFunction>/ops/mp-only</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>dm</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectRemoved:DeleteMarkerCreated</Event><CloudFunction>/ops/dm-only</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>del</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectRemoved:Delete</Event><CloudFunction>/ops/del-only</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>all-r</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectRemoved:*</Event><Event>s3:ObjectRemoved:Delete</Event>\
      <CloudFunction>/ops/all-removed</CloudFunction></CloudFunctionConfiguration>\
    </NotificationConfiguration>";
  put_notify_ok(addr, &host, "evt-bkt", &user, full_xml).await;
  let rules = tenant_rules(&raw_kv, user.tenant_id).await;
  assert_eq!(
    rules.len(),
    10,
    "deduped rules: all-c(4)+post(1)+mp(1)+dm(1)+del(1)+all-r(2)"
  );

  // 3a. POST object triggers only post-only + all-created with kind "post".
  let post_resp =
    send_post_object(addr, &host, "evt-bkt", "data/form.txt", &user, b"post-body").await;
  assert_eq!(post_resp.status, 204, "post body: {}", post_resp.body_str());
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 2);
  let mut targets: Vec<&str> = delta.iter().map(|r| r.target_path.as_str()).collect();
  targets.sort_unstable();
  assert_eq!(targets, vec!["ops/all-created", "ops/post-only"]);
  assert!(
    delta
      .iter()
      .all(|r| r.event_kind == "post" && r.trace_id != 0)
  );
  assert!(
    delta
      .iter()
      .any(|r| r.rule_id == rule_id_for(&rules, "post", "ops/all-created"))
  );
  assert!(
    delta
      .iter()
      .any(|r| r.rule_id == rule_id_for(&rules, "post", "ops/post-only"))
  );
  baseline = outbox_key_set(&rows);

  // 3b. CompleteMultipartUpload triggers only mp-only + all-created with kind "complete_multipart".
  let init = send_signed(
    addr,
    &host,
    "POST",
    "/evt-bkt/data/mp.bin?uploads",
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(init.status, 200);
  let upload_id = xml_tag(init.body_str(), "UploadId");
  let p1 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/evt-bkt/data/mp.bin?partNumber=1&uploadId={upload_id}"),
    user.creds(),
    &[],
    &vec![0x11_u8; 20 * 1024],
  )
  .await;
  assert_eq!(p1.status, 200);
  let et1 = p1
    .header("etag")
    .expect("etag 1")
    .trim_matches('"')
    .to_owned();
  let p2 = send_signed(
    addr,
    &host,
    "PUT",
    &format!("/evt-bkt/data/mp.bin?partNumber=2&uploadId={upload_id}"),
    user.creds(),
    &[],
    &vec![0x22_u8; 10 * 1024],
  )
  .await;
  assert_eq!(p2.status, 200);
  let et2 = p2
    .header("etag")
    .expect("etag 2")
    .trim_matches('"')
    .to_owned();
  let comp_xml = format!(
    "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{et1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{et2}</ETag></Part></CompleteMultipartUpload>"
  );
  let comp = send_signed(
    addr,
    &host,
    "POST",
    &format!("/evt-bkt/data/mp.bin?uploadId={upload_id}"),
    user.creds(),
    &[],
    comp_xml.as_bytes(),
  )
  .await;
  assert_eq!(comp.status, 200);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 2);
  let mut targets: Vec<&str> = delta.iter().map(|r| r.target_path.as_str()).collect();
  targets.sort_unstable();
  assert_eq!(targets, vec!["ops/all-created", "ops/mp-only"]);
  assert!(delta.iter().all(|r| r.event_kind == "complete_multipart"));
  baseline = outbox_key_set(&rows);

  // 3c. Versioned DELETE without versionId emits DeleteMarkerCreated, not Delete.
  let put_ver = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt/data/ver.bin",
    user.creds(),
    &[],
    b"v1",
  )
  .await;
  assert_eq!(put_ver.status, 200);
  let ver_id = put_ver
    .header("x-amz-version-id")
    .expect("version id")
    .to_owned();
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert_eq!(new_rows(&rows, &baseline).len(), 1);
  baseline = outbox_key_set(&rows);

  let dm_del = send_signed(
    addr,
    &host,
    "DELETE",
    "/evt-bkt/data/ver.bin",
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(dm_del.status, 204);
  assert_eq!(dm_del.header("x-amz-delete-marker"), Some("true"));
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 2);
  let mut targets: Vec<&str> = delta.iter().map(|r| r.target_path.as_str()).collect();
  targets.sort_unstable();
  assert_eq!(targets, vec!["ops/all-removed", "ops/dm-only"]);
  assert!(
    delta
      .iter()
      .all(|r| r.event_kind == "delete_marker_created")
  );
  baseline = outbox_key_set(&rows);

  // 3d. Explicit versionId DELETE emits Delete, not DeleteMarkerCreated.
  let ver_del = send_signed(
    addr,
    &host,
    "DELETE",
    &format!("/evt-bkt/data/ver.bin?versionId={ver_id}"),
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(ver_del.status, 204);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 2);
  let mut targets: Vec<&str> = delta.iter().map(|r| r.target_path.as_str()).collect();
  targets.sort_unstable();
  assert_eq!(targets, vec!["ops/all-removed", "ops/del-only"]);
  assert!(delta.iter().all(|r| r.event_kind == "delete"));
  baseline = outbox_key_set(&rows);

  // 4. Pre-commit rollback and aborted multipart leave zero events; retry commits once.
  kv.arm_abort_next_commit();
  let aborted_put = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt/data/abort.bin",
    user.creds(),
    &[],
    b"abort",
  )
  .await;
  assert_eq!(aborted_put.status, 500);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert!(
    new_rows(&rows, &baseline).is_empty(),
    "rolled-back commit must emit zero events"
  );

  put_object_ok(addr, &host, "evt-bkt", "data/abort.bin", &user, b"ok").await;
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 1);
  assert_eq!(delta[0].event_kind, "put");
  assert_eq!(delta[0].target_path, "ops/all-created");
  baseline = outbox_key_set(&rows);

  let mp_abort = send_signed(
    addr,
    &host,
    "POST",
    "/evt-bkt/data/aborted-mp.bin?uploads",
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(mp_abort.status, 200);
  let ab_id = xml_tag(mp_abort.body_str(), "UploadId");
  let ab_del = send_signed(
    addr,
    &host,
    "DELETE",
    &format!("/evt-bkt/data/aborted-mp.bin?uploadId={ab_id}"),
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(ab_del.status, 204);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert!(new_rows(&rows, &baseline).is_empty());

  // 5. Reload rules and verify updated rule ids and filtering take effect immediately.
  let reloaded_xml = "<NotificationConfiguration>\
    <CloudFunctionConfiguration><Id>cp2</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectCreated:Copy</Event><CloudFunction>/ops/copy-v2</CloudFunction></CloudFunctionConfiguration>\
    <CloudFunctionConfiguration><Id>dm2</Id>\
      <Filter><S3Key><FilterRule><Name>prefix</Name><Value>data/</Value></FilterRule></S3Key></Filter>\
      <Event>s3:ObjectRemoved:DeleteMarkerCreated</Event><CloudFunction>/ops/dm-v2</CloudFunction></CloudFunctionConfiguration>\
    </NotificationConfiguration>";
  put_notify_ok(addr, &host, "evt-bkt", &user, reloaded_xml).await;
  let reloaded_rules = tenant_rules(&raw_kv, user.tenant_id).await;
  assert_eq!(reloaded_rules.len(), 2);

  put_object_ok(
    addr,
    &host,
    "evt-bkt",
    "data/after.bin",
    &user,
    b"post-reload",
  )
  .await;
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  assert!(new_rows(&rows, &baseline).is_empty());

  let cp2 = send_signed(
    addr,
    &host,
    "PUT",
    "/evt-bkt/data/after-copy.bin",
    user.creds(),
    &[("x-amz-copy-source", "/src-bkt/seed.bin")],
    b"",
  )
  .await;
  assert_eq!(cp2.status, 200);
  let dm2 = send_signed(
    addr,
    &host,
    "DELETE",
    "/evt-bkt/data/after-copy.bin",
    user.creds(),
    &[],
    b"",
  )
  .await;
  assert_eq!(dm2.status, 204);
  let rows = outbox_rows(&raw_kv, user.tenant_id).await;
  let delta = new_rows(&rows, &baseline);
  assert_eq!(delta.len(), 2);
  let copy_row = delta
    .iter()
    .find(|r| r.event_kind == "copy")
    .expect("missing copy row after reload");
  assert_eq!(copy_row.target_path, "ops/copy-v2");
  assert_eq!(
    copy_row.rule_id,
    rule_id_for(&reloaded_rules, "copy", "ops/copy-v2")
  );
  let dm_row = delta
    .iter()
    .find(|r| r.event_kind == "delete_marker_created")
    .expect("missing delete_marker_created row after reload");
  assert_eq!(dm_row.target_path, "ops/dm-v2");
  assert_eq!(
    dm_row.rule_id,
    rule_id_for(&reloaded_rules, "delete_marker_created", "ops/dm-v2")
  );

  stop.trigger();
  let _ = srv.await;
}
