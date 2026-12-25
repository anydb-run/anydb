//! Per-core server worker host bridging workerd capabilities to hio and PG.

use core::{
  cell::{Cell, RefCell},
  num::NonZeroU64,
  time::Duration,
};
use std::{
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_base::{OrgId, SqlDiag};
use anydb_pg_engine::{EngineCtx, SessionHandle};
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
use anydb_spi_tenant::{EventInput, SessionIdentity, TriggerCtx};
use anydb_spi_type::{DatabaseId, EngineId, Epoch, PrincipalId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EmailBinding, EmailBlobRef, FetchHost, ObjHost,
  OutboundEmailReq, OutboundEmailRes, SocketHost, SqlHost, SqlMeta, SqlRes, SqlRow, SqlStmt, SqlTx,
  SqlVal, WorkerBundle, WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_host::{EgressPolicy, HioFetchHost, HioSocketHost, ObjHostAdapter};
use ihash::{HashMap, HashMapExt};

#[cfg(feature = "mail_send")]
use crate::service::mail_email_binding;

type DbMap = HashMap<u64, HashMap<Box<str>, DbBindingSpec>>;
type ObjMap<O> = HashMap<u64, HashMap<Box<str>, ObjHostAdapter<O>>>;

#[derive(Default)]
pub(crate) struct HostOpGate {
  active_cnt: Cell<usize>,
  idle: hio_sync::Notify,
}

impl HostOpGate {
  #[inline]
  pub(crate) fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }

  pub(crate) async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

struct HostOpGuard {
  gate: Rc<HostOpGate>,
}

impl HostOpGuard {
  fn enter(gate: &Rc<HostOpGate>) -> Self {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    Self {
      gate: Rc::clone(gate),
    }
  }
}

impl Drop for HostOpGuard {
  fn drop(&mut self) {
    let left = self.gate.active_cnt.get().saturating_sub(1);
    self.gate.active_cnt.set(left);
    if left == 0 {
      self.gate.idle.notify_one();
    }
  }
}

thread_local! {
  static NEXT_HOST_GATE: RefCell<Option<Rc<HostOpGate>>> = const { RefCell::new(None) };
}

pub(crate) fn install_next_host_gate(gate: Rc<HostOpGate>) {
  NEXT_HOST_GATE.with(|slot| {
    *slot.borrow_mut() = Some(gate);
  });
}

fn take_host_gate() -> Rc<HostOpGate> {
  NEXT_HOST_GATE
    .with(|slot| slot.borrow_mut().take())
    .unwrap_or_default()
}

/// Per-core `!Send` host used by one server worker runtime.
pub struct ServerWorkerHost<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  obj: O,
  fetch: HioFetchHost,
  socket: HioSocketHost,
  db_map: RefCell<DbMap>,
  obj_map: RefCell<ObjMap<O>>,
  active_tenant: Cell<u64>,
  trigger_ctx: Cell<TriggerCtx>,
  trigger_ts: Cell<u64>,
  event_seq: Cell<u64>,
  op_gate: Rc<HostOpGate>,
}

type StagedRow = (Vec<u8>, Vec<u8>);

#[derive(Default)]
struct EventSink {
  puts: Vec<StagedRow>,
}

impl EventTxnSink for EventSink {
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> ProtoResult<()> {
    self.puts.push((key, value));
    Ok(())
  }

  fn delete(&mut self, _key: Vec<u8>) -> ProtoResult<()> {
    Ok(())
  }
}

fn interpolate(sql: &str, param_li: &[SqlVal]) -> String {
  let mut out = String::with_capacity(sql.len() + param_li.len() * 8);
  let bytes = sql.as_bytes();
  let mut index = 0_usize;
  while index < bytes.len() {
    if bytes[index] == b'$' && index + 1 < bytes.len() && bytes[index + 1].is_ascii_digit() {
      let mut end = index + 1;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      let pos: usize = sql[index + 1..end].parse().unwrap_or(0);
      if let Some(value) = pos.checked_sub(1).and_then(|idx| param_li.get(idx)) {
        out.push_str(&sql_literal(value));
        index = end;
        continue;
      }
    }
    let Some(ch) = sql[index..].chars().next() else {
      break;
    };
    out.push(ch);
    index += ch.len_utf8();
  }
  out
}

fn sql_literal(value: &SqlVal) -> String {
  match value {
    SqlVal::Null => String::from("NULL"),
    SqlVal::Bool(val) => String::from(if *val { "TRUE" } else { "FALSE" }),
    SqlVal::I64(val) => val.to_string(),
    SqlVal::F64(val) => val.to_string(),
    SqlVal::Text(val) => format!("'{}'", val.replace('\'', "''")),
    SqlVal::Blob(bytes) => {
      let mut hex = String::with_capacity(bytes.len() * 2 + 8);
      hex.push_str("'\\x");
      for byte in bytes {
        use core::fmt::Write as _;
        let _ = write!(hex, "{byte:02x}");
      }
      hex.push_str("'::bytea");
      hex
    }
  }
}

fn decode_row(row: &[Option<Vec<u8>>]) -> SqlRow {
  row
    .iter()
    .map(|cell| match cell {
      None => SqlVal::Null,
      Some(bytes) => {
        let text = String::from_utf8_lossy(bytes);
        if let Ok(val) = text.parse::<i64>() {
          SqlVal::I64(val)
        } else if let Ok(val) = text.parse::<f64>() {
          SqlVal::F64(val)
        } else {
          SqlVal::Text(text.into_owned().into_boxed_str())
        }
      }
    })
    .collect()
}

fn sql_diag_err(diag: Box<SqlDiag>) -> WorkerErr {
  WorkerErr::Db(format!("{} ({})", diag.message, diag.sqlstate).into())
}

fn changes_from_tag(tag: &str) -> u64 {
  tag
    .rsplit(' ')
    .next()
    .and_then(|v| v.parse().ok())
    .unwrap_or(0)
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ServerWorkerHost<B, O> {
  /// Builds a host for one worker core from its engine, object backend, and bindings.
  pub fn new(
    engine: Rc<EngineCtx<B>>,
    obj: O,
    db_binding_li: &[DbBindingSpec],
    bucket_binding_li: &[BucketBindingSpec],
  ) -> WorkerResult<Self> {
    let egress = EgressPolicy::strict();
    let fetch = HioFetchHost::new(egress.clone(), 4)?;
    let socket = HioSocketHost::new(egress);
    let mut db_map: DbMap = HashMap::new();
    for spec in db_binding_li {
      db_map
        .entry(spec.tenant_id.get())
        .or_default()
        .insert(spec.binding.clone(), spec.clone());
    }
    let mut obj_map: ObjMap<O> = HashMap::new();
    for spec in bucket_binding_li {
      let prefix = format!(
        "tenant/{}/{}",
        spec.tenant_id,
        spec.prefix.trim_matches('/')
      );
      let adapter = ObjHostAdapter::scoped(obj.clone(), &prefix, spec.read_only)?;
      obj_map
        .entry(spec.tenant_id.get())
        .or_default()
        .insert(spec.binding.clone(), adapter);
    }
    let op_gate = take_host_gate();
    Ok(Self {
      engine,
      obj,
      fetch,
      socket,
      db_map: RefCell::new(db_map),
      obj_map: RefCell::new(obj_map),
      active_tenant: Cell::new(0),
      trigger_ctx: Cell::new(TriggerCtx::new(0)),
      trigger_ts: Cell::new(0),
      event_seq: Cell::new(0),
      op_gate,
    })
  }

  /// Sets the causal context and commit timestamp of the active invocation.
  pub fn set_trigger_ctx(&self, ctx: TriggerCtx, ts_ms: u64) {
    self.trigger_ctx.set(ctx);
    self.trigger_ts.set(ts_ms);
  }

  async fn emit_s3_event(
    &self,
    tenant_id: u64,
    binding: &str,
    key: &str,
    event_kind: &str,
    payload: Vec<u8>,
  ) -> WorkerResult<()> {
    let Some(tenant) = TenantId::new(tenant_id) else {
      return Ok(());
    };
    let plane = self.engine.tenant_plane();
    if plane.cached_tenant(tenant).is_none() || plane.cached_gate(tenant).epoch == Epoch::new(0) {
      match plane.prepare_tenant(tenant).await {
        Ok(()) => {}
        Err(anydb_tenant::Error::NotFound) => return Ok(()),
        Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
      }
    }
    if !plane.has_rules(tenant, EngineId::S3, false) {
      return Ok(());
    }
    let input = EventInput {
      engine_id: EngineId::S3,
      source_path: format!("s3/{binding}/{}", key.trim_start_matches('/')),
      event_kind: event_kind.to_owned(),
      payload,
    };
    let occurred_ms = match self.trigger_ts.get() {
      0 => SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0),
      ts => ts,
    };
    let occ_seq = self.event_seq.get().wrapping_add(1);
    self.event_seq.set(occ_seq);
    let mut sink = EventSink::default();
    let req = EventStageReq {
      origin_tenant_id: tenant,
      occurred_ms,
      occurrence_id: self.trigger_ctx.get().trace_id ^ occ_seq,
      input: &input,
    };
    let ctx = self.trigger_ctx.get();
    match plane.stage_in_txn(&mut sink, &ctx, &req) {
      Ok(_) => {}
      Err(ProtoErr::EmitFailed(_)) => {
        match plane.prepare_tenant(tenant).await {
          Ok(()) => {}
          Err(anydb_tenant::Error::NotFound) => return Ok(()),
          Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
        }
        sink.puts.clear();
        plane
          .stage_in_txn(&mut sink, &ctx, &req)
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
      }
      Err(err) => return Err(WorkerErr::Db(err.to_string().into())),
    }
    let item_li: Vec<WriteItem> = sink
      .puts
      .into_iter()
      .map(|(key, val)| WriteItem {
        key,
        op: WriteOp::Put(val),
        cond: WriteCond::None,
      })
      .collect();
    if !item_li.is_empty() {
      let mut fence_li = Vec::with_capacity(item_li.len());
      for item in &item_li {
        let fence = self
          .engine
          .backend
          .shard_fence(&item.key)
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
        if !fence_li.contains(&fence) {
          fence_li.push(fence);
        }
      }
      self
        .engine
        .backend
        .write_batch(&fence_li, &item_li, None)
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    }
    Ok(())
  }

  /// Registers the per-bundle SQL and object bindings and pins the active tenant.
  pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
    let tenant_id = bundle.path.tenant_id;
    let mut next_db: HashMap<Box<str>, DbBindingSpec> = HashMap::new();
    for spec in &bundle.db_binding_li {
      next_db.insert(spec.binding.clone(), spec.clone());
    }
    let mut next_obj: HashMap<Box<str>, ObjHostAdapter<O>> = HashMap::new();
    for spec in &bundle.bucket_binding_li {
      let prefix = format!("tenant/{tenant_id}/{}", spec.prefix.trim_matches('/'));
      let adapter = ObjHostAdapter::scoped(self.obj.clone(), &prefix, spec.read_only)?;
      next_obj.insert(spec.binding.clone(), adapter);
    }
    self.db_map.borrow_mut().insert(tenant_id.get(), next_db);
    self.obj_map.borrow_mut().insert(tenant_id.get(), next_obj);
    self.active_tenant.set(tenant_id.get());
    Ok(())
  }

  fn db_spec(&self, binding: &str) -> WorkerResult<DbBindingSpec> {
    let tid = self.active_tenant.get();
    self
      .db_map
      .borrow()
      .get(&tid)
      .and_then(|map| map.get(binding))
      .cloned()
      .ok_or_else(|| WorkerErr::Db(format!("unknown db binding `{binding}`").into()))
  }

  fn resolve_identity(&self, spec: &DbBindingSpec) -> WorkerResult<SessionIdentity> {
    let org_id = OrgId::new(spec.tenant_id.get());
    let (org_name, db_id) = {
      let probe = self.engine.probe();
      let dir = probe.dir.borrow();
      let org_name = dir.org_name(org_id).unwrap_or("default").to_owned();
      let db_id = dir.database(org_id, &spec.db_name).map_or(1, |id| id.get());
      (org_name, DatabaseId::new(db_id))
    };
    Ok(SessionIdentity {
      engine_id: EngineId::PG,
      tenant_id: spec.tenant_id,
      tenant_name: Box::from(org_name),
      db_id,
      db_name: spec.db_name.clone(),
      principal_id: PrincipalId::from_nonzero(NonZeroU64::MIN),
      principal_name: Box::from("anydb_worker"),
      is_superuser: true,
      is_system: false,
      can_replicate: false,
      require_tls: false,
      timeout_ceiling_ms: u64::MAX,
    })
  }
}

/// Transaction handle over one pinned embedded SQL session.
pub struct ServerSqlTx<B: KvStore + Clone + 'static> {
  session: SessionHandle<B>,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static> SqlTx for ServerSqlTx<B> {
  async fn query_raw(&mut self, stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let sql = interpolate(&stmt.sql, &stmt.param_li);
    let out = self.session.execute(&sql).await.map_err(sql_diag_err)?;
    Ok(out.row_li.iter().map(|row| decode_row(row)).collect())
  }

  async fn query_all(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let sql = interpolate(&stmt.sql, &stmt.param_li);
    let started = Instant::now();
    let out = self.session.execute(&sql).await.map_err(sql_diag_err)?;
    let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    Ok(SqlRes {
      col_li: out.col_li.into_iter().map(Into::into).collect(),
      row_li: out.row_li.iter().map(|row| decode_row(row)).collect(),
      meta: SqlMeta {
        changes: changes_from_tag(&out.tag),
        last_row_id: None,
        duration_us,
      },
    })
  }

  async fn exec(&mut self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let sql = interpolate(&stmt.sql, &stmt.param_li);
    let started = Instant::now();
    let out = self.session.execute(&sql).await.map_err(sql_diag_err)?;
    let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    Ok(SqlMeta {
      changes: changes_from_tag(&out.tag),
      last_row_id: None,
      duration_us,
    })
  }

  async fn commit(mut self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self
      .session
      .execute("COMMIT")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }

  async fn rollback(mut self) -> WorkerResult<()> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self
      .session
      .execute("ROLLBACK")
      .await
      .map(|_| ())
      .map_err(sql_diag_err)
  }
}

/// Per-binding object handle returned by [`ServerWorkerHost::obj_binding`].
pub struct ServerObjBinding<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  host: &'a ServerWorkerHost<B, O>,
  binding: Box<str>,
  adapter: ObjHostAdapter<O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ObjHost
  for ServerObjBinding<'_, B, O>
{
  async fn head(&self, key: &str) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    let _guard = HostOpGuard::enter(&self.host.op_gate);
    self.adapter.head(key).await
  }

  async fn get(
    &self,
    key: &str,
    opt: anydb_spi_worker::ObjGetOpt,
  ) -> WorkerResult<anydb_spi_worker::ObjGetRes> {
    let _guard = HostOpGuard::enter(&self.host.op_gate);
    self.adapter.get(key, opt).await
  }

  async fn put(
    &self,
    key: &str,
    data: &[u8],
    opt: anydb_spi_worker::ObjPutOpt,
  ) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
    let _guard = HostOpGuard::enter(&self.host.op_gate);
    let res = self.adapter.put(key, data, opt).await?;
    if res.is_some() {
      let payload = format!(
        "{{\"bucket\":\"{}\",\"key\":\"{key}\",\"size\":{}}}",
        self.binding,
        data.len()
      )
      .into_bytes();
      self
        .host
        .emit_s3_event(
          self.host.active_tenant.get(),
          &self.binding,
          key,
          "put",
          payload,
        )
        .await?;
    }
    Ok(res)
  }

  async fn delete_batch(&self, key_li: &[&str]) -> WorkerResult<usize> {
    let _guard = HostOpGuard::enter(&self.host.op_gate);
    let deleted_idx_li = self.adapter.delete_batch_idx(key_li).await?;
    let deleted = deleted_idx_li.len();
    if deleted > 0 {
      let tenant_id = self.host.active_tenant.get();
      for idx in deleted_idx_li {
        if let Some(key) = key_li.get(idx) {
          self
            .host
            .emit_s3_event(tenant_id, &self.binding, key, "delete", b"{}".to_vec())
            .await?;
        }
      }
    }
    Ok(deleted)
  }

  async fn list(
    &self,
    opt: anydb_spi_worker::ObjListOpt,
  ) -> WorkerResult<anydb_spi_worker::ObjListRes> {
    let _guard = HostOpGuard::enter(&self.host.op_gate);
    self.adapter.list(opt).await
  }
}

/// Per-binding SQL handle returned by [`ServerWorkerHost::sql_binding`].
pub struct ServerSqlBinding<B: KvStore + Clone + 'static> {
  engine: Rc<EngineCtx<B>>,
  identity: SessionIdentity,
  op_gate: Rc<HostOpGate>,
}

impl<B: KvStore + Clone + 'static> SqlHost for ServerSqlBinding<B> {
  type Tx = ServerSqlTx<B>;

  async fn query_raw(&self, stmt: &SqlStmt) -> WorkerResult<Vec<SqlRow>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    Ok(
      exec_sql_stmt(&self.engine, &self.identity, stmt)
        .await?
        .row_li,
    )
  }

  async fn query_all(&self, stmt: &SqlStmt) -> WorkerResult<SqlRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    exec_sql_stmt(&self.engine, &self.identity, stmt).await
  }

  async fn exec(&self, stmt: &SqlStmt) -> WorkerResult<SqlMeta> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    Ok(
      exec_sql_stmt(&self.engine, &self.identity, stmt)
        .await?
        .meta,
    )
  }

  async fn batch(&self, stmt_li: &[SqlStmt]) -> WorkerResult<Vec<SqlRes>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut out = Vec::with_capacity(stmt_li.len());
    for stmt in stmt_li {
      out.push(exec_sql_stmt(&self.engine, &self.identity, stmt).await?);
    }
    Ok(out)
  }

  async fn begin_tx(&self) -> WorkerResult<Self::Tx> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    let mut session = SessionHandle::new(Rc::clone(&self.engine), self.identity.clone(), true);
    session.execute("BEGIN").await.map_err(sql_diag_err)?;
    Ok(ServerSqlTx {
      session,
      op_gate: Rc::clone(&self.op_gate),
    })
  }
}

async fn exec_sql_stmt<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  identity: &SessionIdentity,
  stmt: &SqlStmt,
) -> WorkerResult<SqlRes> {
  let sql = interpolate(&stmt.sql, &stmt.param_li);
  let started = Instant::now();
  let mut session = SessionHandle::new(Rc::clone(engine), identity.clone(), true);
  let out = session.execute(&sql).await.map_err(sql_diag_err)?;
  let duration_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
  let changes = changes_from_tag(&out.tag);
  Ok(SqlRes {
    col_li: out.col_li.into_iter().map(Into::into).collect(),
    row_li: out.row_li.iter().map(|row| decode_row(row)).collect(),
    meta: SqlMeta {
      changes,
      last_row_id: None,
      duration_us,
    },
  })
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> FetchHost
  for ServerWorkerHost<B, O>
{
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.fetch.fetch(req, timeout, max_res_byte).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> SocketHost
  for ServerWorkerHost<B, O>
{
  type Stream = anydb_worker_host::HioSocketStream;

  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.socket.connect_tcp(host, port, timeout).await
  }

  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    self.socket.connect_tls(host, port, timeout).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerHost
  for ServerWorkerHost<B, O>
{
  type Obj<'a> = ServerObjBinding<'a, B, O>;
  type Sql<'a> = ServerSqlBinding<B>;

  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    let tid = self.active_tenant.get();
    let adapter = self
      .obj_map
      .borrow()
      .get(&tid)
      .and_then(|map| map.get(binding))
      .cloned()
      .ok_or_else(|| WorkerErr::Obj(format!("unknown obj binding `{binding}`").into()))?;
    Ok(ServerObjBinding {
      host: self,
      binding: Box::from(binding),
      adapter,
    })
  }

  fn sql_binding(&self, binding: &str) -> WorkerResult<Self::Sql<'_>> {
    let spec = self.db_spec(binding)?;
    let identity = self.resolve_identity(&spec)?;
    Ok(ServerSqlBinding {
      engine: Rc::clone(&self.engine),
      identity,
      op_gate: Rc::clone(&self.op_gate),
    })
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> EmailBinding
  for ServerWorkerHost<B, O>
{
  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    #[cfg(feature = "mail_send")]
    {
      let tenant = TenantId::new(self.active_tenant.get()).unwrap_or(TenantId::ROOT);
      let email = mail_email_binding(self.engine.backend.clone(), self.obj.clone(), tenant, 1)
        .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))?;
      email.send_email(binding, req, ctx).await
    }
    #[cfg(not(feature = "mail_send"))]
    {
      let _ = (binding, req, ctx);
      Err(WorkerErr::EmailDenied(Box::from(
        "mail_send feature is disabled",
      )))
    }
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    #[cfg(feature = "mail_send")]
    {
      let tenant = TenantId::new(self.active_tenant.get()).unwrap_or(TenantId::ROOT);
      let email = mail_email_binding(self.engine.backend.clone(), self.obj.clone(), tenant, 1)
        .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))?;
      email.read_email_raw(blob, offset, len).await
    }
    #[cfg(not(feature = "mail_send"))]
    {
      let _ = (blob, offset, len);
      Err(WorkerErr::EmailDenied(Box::from(
        "mail_send feature is disabled",
      )))
    }
  }

  async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    let _guard = HostOpGuard::enter(&self.op_gate);
    #[cfg(feature = "mail_send")]
    {
      let email = mail_email_binding(self.engine.backend.clone(), self.obj.clone(), tenant_id, 1)
        .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))?;
      email.create_account(tenant_id, address).await
    }
    #[cfg(not(feature = "mail_send"))]
    {
      let _ = (tenant_id, address);
      Err(WorkerErr::EmailDenied(Box::from(
        "mail_send feature is disabled",
      )))
    }
  }
}
