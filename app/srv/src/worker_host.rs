//! Per-core worker hosts bridging workerd capabilities to hio, object storage, and PG.

mod generic;
#[cfg(feature = "role-sql")]
mod sql;

pub use self::generic::{GenericWorkerHost, HostOpGate};
#[cfg(feature = "role-sql")]
pub(crate) use self::generic::{HostOpGuard, build_obj_adapters};
#[cfg(feature = "role-sql")]
pub use self::sql::{ServerSqlBinding, ServerSqlTx, decode_rows};

#[cfg(feature = "role-sql")]
mod sql_host {
  use core::{
    cell::{Cell, RefCell},
    num::NonZeroU64,
    time::Duration,
  };
  use std::{
    rc::Rc,
    time::{SystemTime, UNIX_EPOCH},
  };

  use anydb_base::OrgId;
  use anydb_pg_engine::EngineCtx;
  use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
  use anydb_spi_obj::ObjStore;
  use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoErr, ProtoResult};
  use anydb_spi_tenant::{EventInput, SessionIdentity, TriggerCtx};
  use anydb_spi_type::{DatabaseId, EngineId, Epoch, PrincipalId, TenantId};
  use anydb_spi_worker::{
    BucketBindingSpec, DbBindingSpec, EmailBinding, EmailBindingSpec, EmailBlobRef, FetchHost,
    ObjGetOpt, ObjGetRes, ObjHost, ObjListOpt, ObjListRes, ObjPutOpt, OutboundEmailReq,
    OutboundEmailRes, SocketHost, WorkerBundle, WorkerErr, WorkerHost, WorkerReq, WorkerRes,
    WorkerResult,
  };
  #[cfg(feature = "mail_send")]
  use anydb_tenant::ResourceRecord;
  use anydb_worker_host::{EgressPolicy, HioFetchHost, HioSocketHost, ObjHostAdapter};
  use ihash::{HashMap, HashMapExt};
  use serde::Serialize;

  use super::{
    HostOpGate, HostOpGuard, build_obj_adapters,
    sql::{ServerSqlBinding, ServerSqlTx},
  };
  #[cfg(feature = "mail_send")]
  use crate::service::mail_email_binding;

  struct ActiveBindings<O: ObjStore + Clone + 'static> {
    tenant_id: TenantId,
    db: HashMap<Box<str>, DbBindingSpec>,
    obj: HashMap<Box<str>, ObjHostAdapter<O>>,
    bucket_spec_li: Vec<BucketBindingSpec>,
    email: HashMap<Box<str>, EmailBindingSpec>,
  }

  #[derive(Serialize)]
  struct S3PutEventPayload<'a> {
    bucket: &'a str,
    key: &'a str,
    size: usize,
  }

  /// Per-core `!Send` host used by one server worker runtime.
  pub struct ServerWorkerHost<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
    engine: Rc<EngineCtx<B>>,
    obj: O,
    fetch: HioFetchHost,
    socket: HioSocketHost,
    active_bundle: RefCell<Option<ActiveBindings<O>>>,
    trigger_ctx: Cell<TriggerCtx>,
    trigger_ts: Cell<u64>,
    event_seq: Cell<u64>,
    op_gate: Rc<HostOpGate>,
  }

  #[derive(Default)]
  struct EventSink {
    puts: Vec<(Vec<u8>, Vec<u8>)>,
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

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ServerWorkerHost<B, O> {
    /// Builds a host for one worker core from its engine, object backend, and bindings.
    pub fn new(
      engine: Rc<EngineCtx<B>>,
      obj: O,
      db_binding_li: &[DbBindingSpec],
      bucket_binding_li: &[BucketBindingSpec],
    ) -> WorkerResult<Self> {
      Self::with_gate(
        engine,
        obj,
        db_binding_li,
        bucket_binding_li,
        Rc::new(HostOpGate::default()),
      )
    }

    /// Builds a host for one worker core sharing the caller-supplied [`HostOpGate`].
    pub fn with_gate(
      engine: Rc<EngineCtx<B>>,
      obj: O,
      db_binding_li: &[DbBindingSpec],
      bucket_binding_li: &[BucketBindingSpec],
      op_gate: Rc<HostOpGate>,
    ) -> WorkerResult<Self> {
      let egress = EgressPolicy::strict();
      let fetch = HioFetchHost::new(egress.clone(), 4)?;
      let socket = HioSocketHost::new(egress);
      let init_tid = db_binding_li
        .first()
        .map(|s| s.tenant_id)
        .or_else(|| bucket_binding_li.first().map(|s| s.tenant_id));
      let active_bundle = if let Some(tid) = init_tid {
        if db_binding_li.iter().any(|s| s.tenant_id != tid)
          || bucket_binding_li.iter().any(|s| s.tenant_id != tid)
        {
          return Err(WorkerErr::Bundle(Box::from(
            "initial ServerWorkerHost bindings must share one tenant",
          )));
        }
        let db: HashMap<Box<str>, DbBindingSpec> = db_binding_li
          .iter()
          .map(|s| (s.binding.clone(), s.clone()))
          .collect();
        let obj_adapters = build_obj_adapters(&obj, tid, bucket_binding_li)?;
        Some(ActiveBindings {
          tenant_id: tid,
          db,
          obj: obj_adapters,
          bucket_spec_li: bucket_binding_li.to_vec(),
          email: HashMap::new(),
        })
      } else {
        None
      };
      Ok(Self {
        engine,
        obj,
        fetch,
        socket,
        active_bundle: RefCell::new(active_bundle),
        trigger_ctx: Cell::new(TriggerCtx::new(0)),
        trigger_ts: Cell::new(0),
        event_seq: Cell::new(0),
        op_gate,
      })
    }

    /// Returns the count of bindings stored for the currently active bundle.
    #[inline]
    #[must_use]
    pub fn active_binding_cnt(&self) -> usize {
      self.active_bundle.borrow().as_ref().map_or(0, |b| {
        b.db.len() + b.obj.len() + b.bucket_spec_li.len() + b.email.len()
      })
    }

    fn active_tenant_raw(&self) -> u64 {
      self
        .active_bundle
        .borrow()
        .as_ref()
        .map_or(0, |b| b.tenant_id.get())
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
          .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX)),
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
        .map(|(k, v)| WriteItem {
          key: k,
          op: WriteOp::Put(v),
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

    /// Atomically replaces the active bundle's SQL, object, and email bindings (`O(1)` memory).
    pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
      let tid = bundle.path.tenant_id;
      let next_db: HashMap<Box<str>, DbBindingSpec> = bundle
        .db_binding_li
        .iter()
        .map(|s| (s.binding.clone(), s.clone()))
        .collect();
      let next_obj = build_obj_adapters(&self.obj, tid, &bundle.bucket_binding_li)?;
      let next_email: HashMap<Box<str>, EmailBindingSpec> = bundle
        .email_binding_li
        .iter()
        .map(|s| (s.binding.clone(), s.clone()))
        .collect();
      *self.active_bundle.borrow_mut() = Some(ActiveBindings {
        tenant_id: tid,
        db: next_db,
        obj: next_obj,
        bucket_spec_li: bundle.bucket_binding_li.clone(),
        email: next_email,
      });
      Ok(())
    }

    fn db_spec(&self, binding: &str) -> WorkerResult<DbBindingSpec> {
      self
        .active_bundle
        .borrow()
        .as_ref()
        .and_then(|b| b.db.get(binding))
        .cloned()
        .ok_or_else(|| WorkerErr::Db(format!("unknown db binding `{binding}`").into()))
    }

    fn resolve_identity(&self, spec: &DbBindingSpec) -> WorkerResult<SessionIdentity> {
      let org_id = OrgId::new(spec.tenant_id.get());
      let (org_name, db_id) = {
        let probe = self.engine.probe();
        let dir = probe.dir.borrow();
        let org_name = dir
          .org_name(org_id)
          .ok_or_else(|| WorkerErr::Db(format!("unknown tenant {}", spec.tenant_id).into()))?
          .to_owned();
        let db_id = dir
          .database(org_id, &spec.db_name)
          .ok_or_else(|| {
            WorkerErr::Db(
              format!(
                "unknown database `{}` for tenant {}",
                spec.db_name, spec.tenant_id
              )
              .into(),
            )
          })?
          .get();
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
        is_superuser: false,
        is_system: false,
        can_replicate: false,
        require_tls: false,
        timeout_ceiling_ms: u64::MAX,
      })
    }

    #[cfg(feature = "mail_send")]
    async fn resolve_mail_bucket_resource_id(
      &self,
      tenant_id: TenantId,
      bundle_buckets: &[BucketBindingSpec],
    ) -> WorkerResult<u64> {
      let plane = self.engine.tenant_plane();
      if plane.cached_tenant(tenant_id).is_none()
        && let Err(err) = plane.prepare_tenant(tenant_id).await
      {
        return Err(WorkerErr::EmailDenied(
          format!("tenant {tenant_id} unavailable for mail binding: {err}").into(),
        ));
      }
      let res_li: Vec<ResourceRecord> = plane.resources_of(tenant_id).await.map_err(|err| {
        WorkerErr::EmailDenied(format!("load tenant resources failed: {err}").into())
      })?;
      let s3_li: Vec<&ResourceRecord> = res_li
        .iter()
        .filter(|r| r.engine_id == EngineId::S3.get() && r.resource_id > 0)
        .collect();
      if s3_li.is_empty() {
        return Err(WorkerErr::EmailDenied(Box::from(
          "missing tenant object bucket resource for mail binding",
        )));
      }
      if let Some(matched) = s3_li.iter().find(|r| {
        bundle_buckets.iter().any(|spec| {
          let prefix = spec.prefix.trim_matches('/');
          r.name == spec.binding.as_ref() || (!prefix.is_empty() && r.name == prefix)
        })
      }) {
        return Ok(matched.resource_id);
      }
      if let Some(mail_res) = s3_li
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case("mail") || r.namespace == "mail")
      {
        return Ok(mail_res.resource_id);
      }
      if s3_li.len() == 1 {
        return Ok(s3_li[0].resource_id);
      }
      s3_li
        .iter()
        .find(|r| r.name.eq_ignore_ascii_case("default"))
        .map(|r| r.resource_id)
        .ok_or_else(|| {
          WorkerErr::EmailDenied(Box::from(
            "ambiguous tenant object bucket resources for mail binding",
          ))
        })
    }

    #[cfg(feature = "mail_send")]
    async fn resolve_mail_binding(
      &self,
      tenant_id: TenantId,
      binding: Option<&str>,
    ) -> WorkerResult<anydb_mail_core::MailEmailBinding<B, O>> {
      let bundle_buckets = {
        let active = self.active_bundle.borrow();
        let Some(bindings) = active.as_ref() else {
          return Err(WorkerErr::EmailDenied(Box::from(
            "no active bundle for email binding",
          )));
        };
        if bindings.tenant_id != tenant_id {
          return Err(WorkerErr::EmailDenied(Box::from(
            "email binding tenant mismatch",
          )));
        }
        match binding {
          Some(name) if !bindings.email.contains_key(name) => {
            return Err(WorkerErr::EmailDenied(
              format!("unknown email binding `{name}`").into(),
            ));
          }
          None if bindings.email.is_empty() => {
            return Err(WorkerErr::EmailDenied(Box::from(
              "active bundle declares no email binding",
            )));
          }
          _ => bindings.bucket_spec_li.clone(),
        }
      };
      let bucket_resource_id = self
        .resolve_mail_bucket_resource_id(tenant_id, &bundle_buckets)
        .await?;
      mail_email_binding(
        self.engine.backend.clone(),
        self.obj.clone(),
        tenant_id,
        bucket_resource_id,
      )
      .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))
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

    async fn get(&self, key: &str, opt: ObjGetOpt) -> WorkerResult<ObjGetRes> {
      let _guard = HostOpGuard::enter(&self.host.op_gate);
      self.adapter.get(key, opt).await
    }

    async fn put(
      &self,
      key: &str,
      data: &[u8],
      opt: ObjPutOpt,
    ) -> WorkerResult<Option<anydb_spi_obj::ObjMeta>> {
      let _guard = HostOpGuard::enter(&self.host.op_gate);
      let res = self.adapter.put(key, data, opt).await?;
      if res.is_some() {
        let payload = sonic_rs::to_vec(&S3PutEventPayload {
          bucket: &self.binding,
          key,
          size: data.len(),
        })
        .map_err(|err| WorkerErr::Obj(format!("encode s3 put event failed: {err}").into()))?;
        self
          .host
          .emit_s3_event(
            self.host.active_tenant_raw(),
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
        let tenant_id = self.host.active_tenant_raw();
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

    async fn list(&self, opt: ObjListOpt) -> WorkerResult<ObjListRes> {
      let _guard = HostOpGuard::enter(&self.host.op_gate);
      self.adapter.list(opt).await
    }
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
      let adapter = self
        .active_bundle
        .borrow()
        .as_ref()
        .and_then(|b| b.obj.get(binding))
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
        read_only: spec.read_only,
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
        let tenant = self
          .active_bundle
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active tenant for email binding")))?;
        self
          .resolve_mail_binding(tenant, Some(binding))
          .await?
          .send_email(binding, req, ctx)
          .await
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
        let active = self
          .active_bundle
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active tenant for email blob")))?;
        if blob.tenant_id != active {
          return Err(WorkerErr::EmailDenied(Box::from(
            "email blob tenant mismatch",
          )));
        }
        self
          .resolve_mail_binding(active, None)
          .await?
          .read_email_raw(blob, offset, len)
          .await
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
        let active = self
          .active_bundle
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active bundle for email account")))?;
        if active != tenant_id {
          return Err(WorkerErr::EmailDenied(Box::from(
            "email account tenant mismatch",
          )));
        }
        self
          .resolve_mail_binding(tenant_id, None)
          .await?
          .create_account(tenant_id, address)
          .await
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
}

#[cfg(feature = "role-sql")]
pub use self::sql_host::{ServerObjBinding, ServerWorkerHost};
