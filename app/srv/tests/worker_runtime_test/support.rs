use core::{cell::Cell, fmt, time::Duration};
use std::{
  net::{SocketAddr, TcpListener},
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, RoleId, TimeoutCeiling};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_pg_engine::{CreateRoleSpec, EngineCtx};
use anydb_rel_sys::{OutboxEntry, TriggerErrorRecord};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore,
  KvTxn, LockMode, LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_proto::{EventTxnSink, ProtoResult};
use anydb_spi_rel::{
  RelRow, RelScan, RelTxn, RowBatch, RowKeyAad, RowRange, ShardKey, SpiRowCodec,
};
use anydb_spi_tenant::{CapMask, SessionIdentity, sys_table_id};
use anydb_spi_type::{
  DatabaseId, DeadlineMs, EngineId, Epoch, KeyspaceId, PrincipalId, RowScratch, SchemaId, TableId,
  TenantId,
};
use anydb_spi_worker::{WorkerBundle, WorkerErr, WorkerResult};
use anydb_srv::worker_host::{GenericWorkerHost, ServerWorkerHost};
use anydb_tenant::{ERR_LOOP_DEPTH_EXCEEDED, TenantPlane};
use hio::{Runtime, current_net_core, tcp::TcpStream};
use hio_buf::WriteRentExt;
use hio_exec::{sleep, timeout};
use hio_sync::Notify;
use hio_trait::AsyncReadRent;
use hlc_clock::HlcTs;

pub(super) const SCRIPT_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKCkgeyByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOyB9LAogIGFzeW5jIHNjaGVkdWxlZChjdHJsLCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdzY2hlZC50eHQnLCAnY3Jvbi1vaycpOwogIH0sCiAgYXN5bmMgdHJpZ2dlcihldmVudCwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZXZ0LScgKyBldmVudC5ldmVudF9pZCArICcudHh0JywgZXZlbnQucGF5bG9hZCk7CiAgICByZXR1cm4geyBzdGF0dXM6ICdhY2snIH07CiAgfSwKfTsK";
pub(super) const SUSPEND_FETCH_B64: &str = "ZXhwb3J0IGRlZmF1bHQgewogIGFzeW5jIGZldGNoKHJlcSwgZW52KSB7CiAgICBhd2FpdCBlbnYuQVNTRVRTLnB1dCgnZmV0Y2gudHh0JywgJ2ZldGNoLW9rJyk7CiAgICByZXR1cm4gbmV3IFJlc3BvbnNlKCdvaycpOwogIH0sCiAgYXN5bmMgc2NoZWR1bGVkKGN0cmwsIGVudikgewogICAgYXdhaXQgZW52LkFTU0VUUy5wdXQoJ3NjaGVkLnR4dCcsICdjcm9uLW9rJyk7CiAgfSwKICBhc3luYyB0cmlnZ2VyKGV2ZW50LCBlbnYpIHsKICAgIGF3YWl0IGVudi5BU1NFVFMucHV0KCdldnQtJyArIGV2ZW50LmV2ZW50X2lkICsgJy50eHQnLCBldmVudC5wYXlsb2FkKTsKICAgIHJldHVybiB7IHN0YXR1czogJ2FjaycgfTsKICB9LAp9Owo=";
pub(super) const WRANGLER_BUNDLE: &[u8] = include_bytes!("../fixtures/wrangler_verify.js");

pub(super) fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let triple = (u32::from(chunk[0]) << 16)
      | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
      | u32::from(*chunk.get(2).unwrap_or(&0));
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((triple >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(triple & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

pub(super) fn wrangler_deploy_body(tenant_id: u64, cron_li: &str) -> String {
  let b64 = b64_encode(WRANGLER_BUNDLE);
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"anydb-wrangler-verify\",\
     \"entry\":\"index.js\",\"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"binding_li\":[{{\"binding\":\"OPS\",\"db_name\":\"opsdb\",\"read_only\":false}}],\
     \"bucket_li\":[{{\"binding\":\"ASSETS\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"compat_flag_li\":[\"nodejs_compat\"],\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
    WRANGLER_BUNDLE.len()
  )
}

pub(super) async fn pg_identity(
  engine: &Rc<EngineCtx<MemKvStore, TenantPlane<MemKvStore>>>,
  tenant_id: u64,
) -> SessionIdentity {
  let org_id = OrgId::new(tenant_id);
  let tenant_name = format!("tenant-{tenant_id}");
  engine
    .ensure_org_id(org_id, &tenant_name, TimeoutCeiling::default())
    .await
    .expect("org");
  let db = engine
    .ensure_database(org_id, "opsdb", RoleId::new(1))
    .await
    .expect("database");
  let role = engine
    .create_role(CreateRoleSpec::login(
      org_id,
      db.db_id,
      "anydb_worker",
      true,
      CapMask::ALL,
      None,
    ))
    .await
    .expect("role");
  SessionIdentity {
    engine_id: EngineId::PG,
    tenant_id: TenantId::new(tenant_id).unwrap_or(TenantId::ROOT),
    tenant_name: Box::from(tenant_name),
    db_id: DatabaseId::new(db.db_id.get()),
    db_name: Box::from("opsdb"),
    principal_id: PrincipalId::new(role.role_id.get())
      .unwrap_or_else(|| PrincipalId::new(1).expect("pid")),
    principal_name: Box::from("anydb_worker"),
    is_superuser: true,
    is_system: false,
    can_replicate: false,
    require_tls: false,
    timeout_ceiling_ms: u64::MAX,
  }
}

/// Builds one engine context over `store` and a tenant plane sharing it.
pub(super) fn engine_with_plane<B: KvStore + Clone + 'static>(
  store: B,
  cfg: &anydb_pg_engine::AnyDbConfig,
) -> Rc<EngineCtx<B, TenantPlane<B>>> {
  let plane = Rc::new(TenantPlane::new(store.clone()).expect("plane"));
  Rc::new(EngineCtx::from_backend_with_plane(store, plane, cfg).expect("engine"))
}

pub(super) fn deploy_body_with(tenant_id: u64, b64: &str, size: usize, cron_li: &str) -> String {
  deploy_body_for_bucket(tenant_id, b64, size, cron_li, "ASSETS")
}

// The host emits s3/{binding}/... and the notification registry requires a valid bucket name.
pub(super) fn s3_loop_body(tenant_id: u64) -> String {
  const SCRIPT: &[u8] = br#"export default {
    async trigger(event, env) {
      await env.assets.put('evt-' + event.event_id + '.txt', event.payload);
      return { status: 'ack' };
    }
  };"#;
  deploy_body_for_bucket(tenant_id, &b64_encode(SCRIPT), SCRIPT.len(), "[]", "assets")
}

fn deploy_body_for_bucket(
  tenant_id: u64,
  b64: &str,
  size: usize,
  cron_li: &str,
  binding: &str,
) -> String {
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"ops\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{size},\"crc32\":\"\",\"encoding\":\"identity\"}}],\
     \"bucket_li\":[{{\"binding\":\"{binding}\",\"prefix\":\"certs\",\"read_only\":false}}],\
     \"cron_li\":{cron_li},\"compat_date\":\"2026-01-01\",\"etag\":\"\"}},\
     \"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}"
  )
}

pub(super) fn deploy_body() -> String {
  deploy_body_with(7, SCRIPT_B64, 294, "[\"* * * * *\"]")
}

pub(super) fn deploy_body_no_cron(tenant_id: u64) -> String {
  deploy_body_with(tenant_id, SCRIPT_B64, 294, "[]")
}

#[derive(Default)]
pub(super) struct CaptureSink {
  pub(super) puts: Vec<(Vec<u8>, Vec<u8>)>,
}
impl EventTxnSink for CaptureSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }
}

pub(super) fn rel_table_id_from_key(key: &[u8]) -> Option<TableId> {
  let off = match key.first().copied()? {
    b's' => 2usize.checked_add(usize::from(*key.get(1)?))?,
    b't' => 1,
    _ => return None,
  };
  Some(TableId::new(u64::from_be_bytes(
    key.get(off..off + 8)?.try_into().ok()?,
  )))
}

pub(super) async fn commit_sink(store: &MemKvStore, sink: CaptureSink) {
  let fences: Vec<_> = sink
    .puts
    .iter()
    .map(|(k, _)| store.shard_fence(k).expect("fence"))
    .collect();
  let mut txn = store.begin(None).await.expect("txn");
  for (key, val) in sink.puts {
    txn.put(key, val).expect("put");
  }
  txn.commit(&fences, None).await.expect("commit");
}

pub(super) fn free_port() -> SocketAddr {
  TcpListener::bind("127.0.0.1:0")
    .expect("bind")
    .local_addr()
    .expect("addr")
}

pub(super) fn test_rt() -> hio::Runtime {
  Runtime::new().expect("runtime")
}

pub(super) fn decode_outbox_row(kv_key: &[u8], raw: &[u8]) -> OutboxEntry {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .expect("srow");
  OutboxEntry::decode(&decoded).expect("OutboxEntry")
}

pub(super) fn decode_trigger_error_row(kv_key: &[u8], raw: &[u8]) -> TriggerErrorRecord {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let decoded = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .expect("srow");
  TriggerErrorRecord::decode(&decoded).expect("TriggerErrorRecord")
}

pub(super) fn decode_trigger_error_row_buf(raw: anydb_spi_rel::RawRow<'_>) -> TriggerErrorRecord {
  let key = anydb_spi_rel::static_row_aad_key(TriggerErrorRecord::TABLE, raw.shard, raw.handle)
    .expect("trigger error key");
  decode_trigger_error_row(&key, raw.val)
}

pub(super) fn now_ms_sec() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
    .unwrap_or(0)
}

pub(super) async fn count_obj(obj: &MemObjStore, scope: &str) -> usize {
  obj
    .list_page(&ListPageReq {
      prefix: Box::from(scope),
      start_after: None,
      limit: 64,
    })
    .await
    .expect("list")
    .item_li
    .len()
}

pub(super) async fn scan_loop_error(store: &MemKvStore, tenant: TenantId) -> bool {
  scan_loop_error_depth(store, tenant, 2).await
}

pub(super) async fn scan_loop_error_depth(
  store: &MemKvStore,
  tenant: TenantId,
  expected_depth: u8,
) -> bool {
  let plane = TenantPlane::new(store.clone()).expect("plane");
  let txn = plane
    .rel()
    .begin(
      tenant,
      DatabaseId::new(0),
      SchemaId::new(0),
      TriggerErrorRecord::TABLE,
    )
    .await
    .expect("begin");
  let mut scan = txn
    .scan(
      TriggerErrorRecord::TABLE,
      &RowRange::all_in_shard(ShardKey::from_u64(tenant.get()), 64),
    )
    .await
    .expect("scan");
  let mut batch = RowBatch::new();
  while scan.next_batch(&mut batch, 16).await.expect("next") > 0 {
    for raw in batch.iter() {
      let rec = decode_trigger_error_row_buf(raw);
      if rec.code == ERR_LOOP_DEPTH_EXCEEDED {
        assert_eq!(rec.hop_depth, expected_depth);
        assert!(rec.message.contains("LOOP_DEPTH_EXCEEDED"));
        let _ = txn.rollback().await;
        return true;
      }
    }
  }
  let _ = txn.rollback().await;
  false
}

async fn raw_request(addr: SocketAddr, request: &str) -> Result<String, String> {
  let mut stream = timeout(
    Duration::from_millis(500),
    TcpStream::connect(current_net_core(), addr),
  )
  .await
  .map_err(|_| String::from("connect timed out"))?
  .map_err(|e| format!("connect failed: {e}"))?;
  let (written, _) = stream.write_all(request.as_bytes().to_vec()).await;
  written.map_err(|e| format!("write failed: {e}"))?;
  let mut body = Vec::new();
  loop {
    let (res, chunk) = timeout(
      Duration::from_millis(500),
      stream.read(vec![0_u8; 16 * 1024]),
    )
    .await
    .map_err(|_| String::from("read timed out"))?;
    let cnt = res.map_err(|e| format!("read failed: {e}"))?;
    if cnt == 0 {
      break;
    }
    body.extend_from_slice(&chunk.as_slice()[..cnt]);
  }
  Ok(String::from_utf8_lossy(&body).into_owned())
}

pub(super) async fn probe(addr: SocketAddr, request: &str) -> Result<String, String> {
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    match raw_request(addr, request).await {
      Ok(r) => return Ok(r),
      Err(_) if Instant::now() < deadline => sleep(Duration::from_millis(20)).await,
      Err(err) => return Err(err),
    }
  }
}

#[derive(Clone)]
pub(super) struct FaultyKvStore {
  pub(super) inner: MemKvStore,
  pub(super) fail_cron_claims: Rc<Cell<u8>>,
  pub(super) fail_trig_scans: Rc<Cell<u8>>,
  pub(super) fail_reads: Rc<Cell<bool>>,
}
pub(super) struct FaultyTxn {
  inner: <MemKvStore as KvStore>::Txn,
  fail_cron_claims: Rc<Cell<u8>>,
  fail_trig_scans: Rc<Cell<u8>>,
  fail_reads: Rc<Cell<bool>>,
  writes_cron_run: bool,
}
fn is_cron_run_key(key: &[u8]) -> bool {
  key.len() >= 18
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::CRON_RUN.get().to_be_bytes()
}
fn is_outbox_key(key: &[u8]) -> bool {
  key.len() >= 18
    && key[0] == b's'
    && key[1] == 8
    && key[10..18] == sys_table_id::OUTBOX.get().to_be_bytes()
}

impl KvTxn for FaultyTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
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
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
    self.inner.scan(range, deadline).await
  }
  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
    self.inner.scan_into(range, out, deadline).await
  }
  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.put(key, val)
  }
  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.put_cond(key, val, cond)
  }
  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
    self.inner.delete(key)
  }
  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.writes_cron_run |= is_cron_run_key(&key);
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
    if self.writes_cron_run && self.fail_cron_claims.get() > 0 {
      self.fail_cron_claims.set(self.fail_cron_claims.get() - 1);
      return Err(KvErr::Unavailable(Box::from("injected cron claim failure")));
    }
    self.inner.commit(fence_li, deadline).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FaultyKvStore {
  type Txn = FaultyTxn;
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
    if self.fail_reads.get() {
      return Err(KvErr::Unavailable(Box::from("injected kv read failure")));
    }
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
    if is_outbox_key(&range.start) && self.fail_trig_scans.get() > 0 {
      self.fail_trig_scans.set(self.fail_trig_scans.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected trigger queue failure",
      )));
    }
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
    Ok(FaultyTxn {
      inner: self.inner.begin(deadline).await?,
      fail_cron_claims: Rc::clone(&self.fail_cron_claims),
      fail_trig_scans: Rc::clone(&self.fail_trig_scans),
      fail_reads: Rc::clone(&self.fail_reads),
      writes_cron_run: false,
    })
  }
}

impl CdcSource for FaultyKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

#[derive(Clone)]
pub(super) struct CountingObjStore {
  pub(super) inner: MemObjStore,
  pub(super) head_cnt: Rc<Cell<u64>>,
  pub(super) park_tenant_put: Rc<Cell<bool>>,
  pub(super) park_entered: Rc<Notify>,
  pub(super) park_release: Rc<Notify>,
}
impl CountingObjStore {
  pub(super) fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      head_cnt: Rc::new(Cell::new(0)),
      park_tenant_put: Rc::new(Cell::new(false)),
      park_entered: Rc::new(Notify::new()),
      park_release: Rc::new(Notify::new()),
    }
  }
}
impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str().starts_with("tenant/") && self.park_tenant_put.replace(false) {
      self.park_entered.notify_one();
      self.park_release.notified().await;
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
    self.head_cnt.set(self.head_cnt.get() + 1);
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

pub(super) trait PrepBundle {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()>;
}

impl<B: KvStore + Clone + 'static> PrepBundle for GenericWorkerHost<B, MemObjStore> {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    GenericWorkerHost::prepare_bundle(self, bundle)
  }
}

impl<B: KvStore + Clone + 'static> PrepBundle for ServerWorkerHost<B, MemObjStore, TenantPlane<B>> {
  fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    ServerWorkerHost::prepare_bundle(self, bundle)
  }
}

pub(super) fn assert_write_fault<T: fmt::Debug>(res: WorkerResult<T>) {
  assert!(
    matches!(&res, Err(WorkerErr::Db(msg)) if msg.contains("kv write fault")),
    "expected kv write fault, got {res:?}"
  );
}
