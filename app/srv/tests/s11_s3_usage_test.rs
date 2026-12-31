#![cfg(feature = "role-s3")]

//! S11 production wiring test: server hooks, sorted usage collector puts, and
//! KV quota lease enforcement across gateway instances.

#[path = "s11_s3_usage/reconcile_fold.rs"]
mod reconcile_fold;

use core::{
  cell::{Cell, RefCell},
  str::from_utf8,
  time::Duration,
};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{UsageDeltaRow, UsageMetaDeltaRow};
use anydb_s3_gateway::{
  S3GatewayCfg, SigV4SignReq, bind_s3_gateway_with_hooks, provision_s3_credential,
  sign_sigv4_headers,
  usage_quota::{S3UsageAccumulator, S3UsageBucketKey, S3UsageCounters, S3UsageFlushEntry},
};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, ScanStatus, ShardFence, VersionedVal,
  WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RowKeyAad, SpiRowCodec};
use anydb_spi_tenant::{AuthSession, CapMask, TriggerCtx};
use anydb_spi_type::{
  DeadlineMs, EngineId, EngineMask, Epoch, HlcTs, KeyspaceId, PrincipalId, RowScratch,
  TenantId,
};
use anydb_srv::server::s3_usage;
use anydb_tenant::TenantPlane;
use hio::{
  buf::LocalBuf,
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
};
use hio_chan::mpsc::bounded_local_async;
use hio_sync::Notify;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

type WriteBatchLog = Rc<RefCell<Vec<Vec<(Vec<u8>, WriteCond)>>>>;

#[derive(Clone)]
struct TraceKv {
  inner: MemKvStore,
  batches: WriteBatchLog,
  fail: Rc<Cell<bool>>,
  failed: Rc<Notify>,
}

impl TraceKv {
  fn new(inner: MemKvStore) -> Self {
    Self {
      inner,
      batches: Rc::new(RefCell::new(Vec::new())),
      fail: Rc::new(Cell::new(false)),
      failed: Rc::new(Notify::new()),
    }
  }
}

impl KvStore for TraceKv {
  type Txn = MemKvTxn;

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
    self.inner.get(key, ts, dl).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, dl).await
  }

  async fn batch_get(
    &self,
    keys: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(keys, ts, dl).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, ts, dl).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, ts, out, dl).await
  }

  async fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    if self.fail.get() {
      self.failed.notify_one();
      return Err(KvErr::Unavailable("injected s3 usage flush failure".into()));
    }
    self
      .batches
      .borrow_mut()
      .push(items.iter().map(|it| (it.key.clone(), it.cond)).collect());
    self.inner.write_batch(fences, items, dl).await
  }

  async fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(fences, start, end, dl).await
  }

  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<MemKvTxn> {
    self.inner.begin(dl).await
  }
}

fn counters(bytes: i64, objs: i64) -> S3UsageCounters {
  S3UsageCounters {
    raw: RawUsageDelta::new(0, 1, bytes),
    meta: MetaUsageDelta::new(0, 0, 0, objs),
  }
}

async fn setup_tenant(plane: &TenantPlane<MemKvStore>, name: &str) -> (TenantId, String, Vec<u8>) {
  plane.bootstrap_root(EngineMask::ALL).await.expect("root");
  let meta = plane
    .create_tenant(TenantId::ROOT, TenantId::ROOT, name, Some(name))
    .await
    .expect("tenant");
  let tid = TenantId::new(meta.tenant_id).expect("tid");
  let admin = AuthSession {
    tenant_id: tid,
    principal_id: PrincipalId::new(1).expect("p1"),
    engine_id: EngineId::S3,
    cap_mask: CapMask::ALL,
    trigger_ctx: TriggerCtx::new(0),
    is_system: false,
  };
  let principal = plane
    .create_principal(&admin, &format!("{name}-owner"), CapMask::ALL)
    .await
    .expect("principal");
  let secret = b"s11-srv-secret";
  let (ak, _) = provision_s3_credential(plane, &admin, principal.principal_id, secret)
    .await
    .expect("s3 credential");
  (tid, ak, secret.to_vec())
}

struct Resp {
  status: u16,
  body: Vec<u8>,
}

struct GatewayClient {
  addr: SocketAddr,
  host: String,
  ak: String,
  sk: Vec<u8>,
}

impl GatewayClient {
  fn new(addr: SocketAddr, ak: String, sk: Vec<u8>) -> Self {
    Self {
      addr,
      host: addr.to_string(),
      ak,
      sk,
    }
  }

  async fn request(&self, method: &str, target: &str, body: &[u8]) -> Resp {
    let (path, raw_query) = target.split_once('?').unwrap_or((target, ""));
    let (auth, amz_date, payload_hash) = sign_sigv4_headers(&SigV4SignReq {
      method,
      host: &self.host,
      path,
      raw_query,
      access_key: &self.ak,
      secret: &self.sk,
      region: "us-east-1",
      body,
    })
    .expect("sign");
    let mut wire = format!(
      "{method} {target} HTTP/1.1\r\nHost: {}\r\nAuthorization: {auth}\r\nx-amz-date: {amz_date}\r\nx-amz-content-sha256: {payload_hash}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
      self.host,
      body.len(),
    )
    .into_bytes();
    wire.extend_from_slice(body);
    let mut stream = TcpStream::connect(current_net_core(), self.addr)
      .await
      .expect("tcp connect");
    let mut off = 0usize;
    while off < wire.len() {
      let end = (off + 64 * 1024).min(wire.len());
      let chunk = LocalBuf::from_vec(wire[off..end].to_vec());
      let (res, _) = stream.write(chunk).await;
      let written = res.expect("tcp write");
      assert!(written > 0);
      off += written;
    }
    let mut raw = Vec::new();
    let head_end;
    loop {
      let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
      let n = res.expect("tcp read");
      assert!(n > 0, "incomplete response head");
      raw.extend_from_slice(&buf[..n]);
      if let Some(pos) = raw.windows(4).position(|win| win == b"\r\n\r\n") {
        head_end = pos;
        break;
      }
    }
    let head = from_utf8(&raw[..head_end]).expect("utf8 head");
    let mut lines = head.split("\r\n");
    let status = lines
      .next()
      .expect("status line")
      .split_whitespace()
      .nth(1)
      .expect("status code")
      .parse::<u16>()
      .expect("u16 status");
    let mut content_len = None;
    let mut chunked = false;
    for line in lines {
      if let Some((key, val)) = line.split_once(':') {
        if key.trim().eq_ignore_ascii_case("content-length") {
          content_len = val.trim().parse::<usize>().ok();
        } else if key.trim().eq_ignore_ascii_case("transfer-encoding")
          && val.to_ascii_lowercase().contains("chunked")
        {
          chunked = true;
        }
      }
    }
    let body_start = head_end + 4;
    let resp = if let Some(cl) = content_len {
      while raw.len() < body_start + cl {
        let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
        let n = res.expect("read body");
        assert!(n > 0, "truncated response body");
        raw.extend_from_slice(&buf[..n]);
      }
      Resp {
        status,
        body: raw[body_start..body_start + cl].to_vec(),
      }
    } else {
      loop {
        let (res, buf) = stream.read(vec![0u8; 64 * 1024]).await;
        let n = res.expect("read body");
        if n == 0 {
          break;
        }
        raw.extend_from_slice(&buf[..n]);
      }
      let tail = &raw[body_start..];
      Resp {
        status,
        body: if chunked {
          decode_chunked(tail)
        } else {
          tail.to_vec()
        },
      }
    };
    let _ = stream.close().await;
    resp
  }
}

fn decode_chunked(mut buf: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  loop {
    let Some(crlf) = buf.windows(2).position(|win| win == b"\r\n") else {
      return out;
    };
    let Ok(size_text) = from_utf8(&buf[..crlf]) else {
      return out;
    };
    let Ok(size) = usize::from_str_radix(size_text.trim(), 16) else {
      return out;
    };
    buf = &buf[crlf + 2..];
    if size == 0 || buf.len() < size + 2 {
      return out;
    }
    out.extend_from_slice(&buf[..size]);
    buf = &buf[size + 2..];
  }
}

fn quota_xml(max_bytes: u64, max_objs: u64) -> Vec<u8> {
  format!(
    "<QuotaConfiguration><MaxLogicalBytes>{max_bytes}</MaxLogicalBytes><MaxObjectCount>{max_objs}</MaxObjectCount></QuotaConfiguration>"
  )
  .into_bytes()
}

fn static_row_table_id(key: &[u8]) -> Option<u64> {
  if key.first() != Some(&b's') {
    return None;
  }
  let shard_len = usize::from(*key.get(1)?);
  let start = 2 + shard_len;
  let bytes: [u8; 8] = key.get(start..start + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(bytes))
}

fn decode_delta_row(kv_key: &[u8], raw: &[u8]) -> UsageDeltaRow {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .expect("decode usage delta row");
  UsageDeltaRow::decode(&decoded).expect("UsageDeltaRow")
}

fn decode_meta_row(kv_key: &[u8], raw: &[u8]) -> UsageMetaDeltaRow {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .expect("decode usage meta delta row");
  UsageMetaDeltaRow::decode(&decoded).expect("UsageMetaDeltaRow")
}

#[hio::test]
async fn collector_folds_retains_dirty_keys_and_accumulates_cas_deltas() {
  let kv = TraceKv::new(MemKvStore::new());
  let (tx, rx) = bounded_local_async::<Vec<S3UsageFlushEntry>>(16);
  let collector = s3_usage::S3UsageCollector::new(kv.clone(), 7, 3, rx);
  let stop = Shutdown::new();
  let collector_stop = stop.clone();
  let task = spawn_local(async move {
    collector.run(collector_stop).await;
  });
  let acc = S3UsageAccumulator::new(s3_usage::ServerS3UsageSink::new(tx));
  let tid = TenantId::new(5).expect("tid");
  let key_a = S3UsageBucketKey {
    tenant_id: tid,
    bucket_id: 11,
    incarnation: 2,
    hour_ts: 3_600_000,
  };
  let key_b = S3UsageBucketKey {
    bucket_id: 10,
    ..key_a
  };
  kv.fail.set(true);
  acc.record(key_a, counters(300, 1));
  acc.record(key_b, counters(100, 1));
  assert_eq!(acc.flush(), 2);
  timeout(Duration::from_secs(3), kv.failed.notified())
    .await
    .expect("collector attempted a transient flush");
  kv.fail.set(false);
  acc.record(key_a, counters(250, 1));
  assert_eq!(acc.flush(), 1);
  sleep(Duration::from_millis(20)).await;
  acc.record(key_a, counters(150, 1));
  assert_eq!(acc.flush(), 1);
  stop.trigger();
  let _ = task.await;
  let recorded = kv.batches.borrow().clone();
  assert_eq!(
    recorded.len(),
    2,
    "post-failure and follow-up flushes succeed"
  );
  let batch = &recorded[0];
  assert_eq!(batch.len(), 4, "dirty keys retained across the failure");
  assert!(batch.windows(2).all(|win| win[0].0 <= win[1].0));
  assert!(batch.iter().all(|(_, cond)| *cond == WriteCond::IfAbsent));
  let second = &recorded[1];
  assert_eq!(second.len(), 2, "follow-up flush accumulates key_a via CAS");
  assert!(
    second
      .iter()
      .all(|(_, cond)| matches!(cond, WriteCond::IfVersion(_)))
  );
  let rows: Vec<KvPair> = kv
    .inner
    .scan(&KeyRange::forward(vec![b's'], vec![b't'], 64), None, None)
    .await
    .expect("scan usage rows");
  assert_eq!(rows.len(), 4);
  let delta_rows: Vec<UsageDeltaRow> = rows
    .iter()
    .filter(|pair| static_row_table_id(&pair.key) == Some(UsageDeltaRow::TABLE.get()))
    .map(|pair| decode_delta_row(&pair.key, &pair.val))
    .collect();
  assert_eq!(delta_rows.len(), 2);
  let row_a = delta_rows
    .iter()
    .find(|row| row.subject_id == key_a.bucket_id)
    .expect("key_a delta row");
  assert_eq!(row_a.byte_cnt, 700, "same-hour flushes must accumulate");
  assert_eq!(row_a.obj_cnt, 3);
  let row_b = delta_rows
    .iter()
    .find(|row| row.subject_id == key_b.bucket_id)
    .expect("key_b delta row");
  assert_eq!(row_b.byte_cnt, 100);
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn server_hooks_enforce_kv_lease_across_gateway_instances() {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = TenantPlane::new(kv.clone()).expect("plane");
  let (_tid, ak, sk) = setup_tenant(&plane, "s11hooks").await;
  let stop = Shutdown::new();
  let mut clients = Vec::new();
  let mut tasks = Vec::new();
  for node_id in [1u64, 2] {
    let hooks = s3_usage::server_s3_hooks(kv.clone(), node_id, 1, stop.clone());
    let cfg = S3GatewayCfg {
      max_skew_secs: None,
      ..S3GatewayCfg::default()
    };
    let bound = bind_s3_gateway_with_hooks(
      "127.0.0.1:0".parse().expect("addr"),
      kv.clone(),
      obj.clone(),
      cfg,
      stop.clone(),
      hooks,
    )
    .expect("bind");
    let addr = bound.local_addr().expect("local addr");
    clients.push(GatewayClient::new(addr, ak.clone(), sk.clone()));
    tasks.push(hio::spawn_local(async move {
      let _ = bound.serve().await;
    }));
  }
  let c1 = &clients[0];
  let c2 = &clients[1];
  assert_eq!(c1.request("PUT", "/split", b"").await.status, 200);
  assert_eq!(
    c1.request("PUT", "/split?quota", &quota_xml(600, 10))
      .await
      .status,
    200
  );
  assert_eq!(
    c1.request("PUT", "/split/obj1.bin", &[0x11u8; 300])
      .await
      .status,
    200
  );
  // Gateway 2 seeds 300 of 600 locally, but the shared KV lease slice held by
  // gateway 1 rejects its 200-byte write.
  assert_eq!(
    c2.request("PUT", "/split/obj2.bin", &[0x22u8; 200])
      .await
      .status,
    507
  );
  let usage = c2.request("GET", "/split?usage", b"").await;
  assert_eq!(usage.status, 200);
  let text = from_utf8(&usage.body).expect("utf8 usage");
  assert!(text.contains("<LogicalBytes>300</LogicalBytes>"), "{text}");
  stop.trigger();
  for task in tasks {
    let _ = task.await;
  }
  sleep(Duration::from_millis(10)).await;
}

#[hio::test]
async fn multicore_and_multinode_collectors_accumulate_without_pk_overwrite() {
  let kv = MemKvStore::new();
  let stop = Shutdown::new();
  let tid = TenantId::new(9).expect("tid");
  let key = S3UsageBucketKey {
    tenant_id: tid,
    bucket_id: 42,
    incarnation: 1,
    hour_ts: 3_600_000,
  };

  // Two collectors sharing `(node_id = 7, boot_epoch = 3)` (multi-core on one node)
  // plus one collector on `(node_id = 8, boot_epoch = 3)` (second node).
  let specs = [
    (7u64, 300i64, 1i64, 10i64),
    (7, 400, 2, 20),
    (8, 500, 3, 30),
  ];
  let mut tasks = Vec::new();
  let mut accs = Vec::new();
  for (node_id, bytes, objs, meta_bytes) in specs {
    let (tx, rx) = bounded_local_async::<Vec<S3UsageFlushEntry>>(16);
    let collector = s3_usage::S3UsageCollector::new(kv.clone(), node_id, 3, rx);
    let c_stop = stop.clone();
    tasks.push(spawn_local(async move {
      collector.run(c_stop).await;
    }));
    let acc = S3UsageAccumulator::new(s3_usage::ServerS3UsageSink::new(tx));
    acc.record(
      key,
      S3UsageCounters {
        raw: RawUsageDelta::new(0, 1, bytes),
        meta: MetaUsageDelta::new(meta_bytes, 0, 0, objs),
      },
    );
    accs.push(acc);
  }
  for acc in &accs {
    assert_eq!(acc.flush(), 1);
  }
  sleep(Duration::from_millis(20)).await;
  stop.trigger();
  for task in tasks {
    let _ = task.await;
  }

  let rows: Vec<KvPair> = kv
    .scan(&KeyRange::forward(vec![b's'], vec![b't'], 64), None, None)
    .await
    .expect("scan usage rows");
  let delta_rows: Vec<UsageDeltaRow> = rows
    .iter()
    .filter(|pair| static_row_table_id(&pair.key) == Some(UsageDeltaRow::TABLE.get()))
    .map(|pair| decode_delta_row(&pair.key, &pair.val))
    .collect();
  assert_eq!(delta_rows.len(), 1);
  assert_eq!(delta_rows[0].byte_cnt, 1_200);
  assert_eq!(delta_rows[0].obj_cnt, 6);
  assert_eq!(delta_rows[0].req_cnt, 3);

  let meta_rows: Vec<UsageMetaDeltaRow> = rows
    .iter()
    .filter(|pair| static_row_table_id(&pair.key) == Some(UsageMetaDeltaRow::TABLE.get()))
    .map(|pair| decode_meta_row(&pair.key, &pair.val))
    .collect();
  assert_eq!(meta_rows.len(), 2);
  let node7 = meta_rows
    .iter()
    .find(|row| row.node_id == 7)
    .expect("node 7 meta");
  assert_eq!((node7.byte_cnt, node7.obj_cnt), (30, 3));
  let node8 = meta_rows
    .iter()
    .find(|row| row.node_id == 8)
    .expect("node 8 meta");
  assert_eq!((node8.byte_cnt, node8.obj_cnt), (30, 3));
  sleep(Duration::from_millis(10)).await;
}
