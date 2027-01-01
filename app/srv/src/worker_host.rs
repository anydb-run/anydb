//! Per-core worker hosts bridging workerd capabilities to hio, object storage, and PG.

mod gate;
mod generic;
mod s3_event;
#[cfg(feature = "role-sql")]
mod sql;
#[cfg(feature = "role-sql")]
mod valkey;

#[cfg(feature = "mail_send")]
pub(crate) use self::gate::HostOpGuard;
#[cfg(feature = "mail_send")]
pub use self::mail_raw::{TransientEmailRawGuard, TransientEmailRawStore};
#[cfg(feature = "role-sql")]
pub use self::sql::{ServerSqlBinding, ServerSqlTx, decode_rows};
pub use self::{
  gate::{
    CommitTicket, HostOpGate, NoObjHost, NoSqlHost, NoSqlTx, NoValkeyHost, ScopedBindingGate,
  },
  generic::{GenericCoreFactory, GenericObjBinding, GenericWorkerHost, GenericWorkerdCore},
  s3_event::{S3_EVENT_PAYLOAD_MAGIC, S3_EVENT_PAYLOAD_VERSION, S3EventKind, S3EventPayload},
};

#[cfg(feature = "mail_send")]
mod mail_raw {
  use core::cell::RefCell;
  use std::rc::Rc;

  use anydb_spi_type::TenantId;
  use anydb_spi_worker::{EmailBlobRef, WorkerErr, WorkerResult};
  use ihash::HashMap;

  pub(crate) const TRANSIENT_EMAIL_RAW_PREFIX: &str = "mem://sync-inbound/";
  const MAX_TRANSIENT_EMAIL_RAW_ENTRIES: usize = 64;
  const MAX_TRANSIENT_EMAIL_RAW_TOTAL_BYTES: usize = 128 * 1024 * 1024;
  const MAX_TRANSIENT_EMAIL_CHUNK_BYTES: usize = 4 * 1024 * 1024;

  struct TransientEmailRawEntry {
    tenant_id: TenantId,
    raw: Rc<[u8]>,
  }

  #[derive(Default)]
  struct TransientEmailRawInner {
    next_seq: u64,
    total_bytes: usize,
    map: HashMap<Box<str>, TransientEmailRawEntry>,
  }

  /// Bounded per-core transient raw-email store for synchronous SMTP `DATA` worker reads.
  #[derive(Clone, Default)]
  pub struct TransientEmailRawStore {
    inner: Rc<RefCell<TransientEmailRawInner>>,
  }

  /// RAII lease removing the transient email payload immediately when invocation ends or cancels.
  pub struct TransientEmailRawGuard {
    inner: Rc<RefCell<TransientEmailRawInner>>,
    key: Box<str>,
  }

  impl Drop for TransientEmailRawGuard {
    fn drop(&mut self) {
      let mut inner = self.inner.borrow_mut();
      if let Some(entry) = inner.map.remove(self.key.as_ref()) {
        inner.total_bytes = inner.total_bytes.saturating_sub(entry.raw.len());
      }
    }
  }

  impl TransientEmailRawStore {
    /// Returns `true` when `object_key` names a short-lived sync-inbound memory stream.
    #[inline]
    #[must_use]
    pub fn is_transient_key(object_key: &str) -> bool {
      object_key.starts_with(TRANSIENT_EMAIL_RAW_PREFIX)
    }

    /// Registers `raw_eml` for `tenant_id` within bounded memory limits and returns a scoped key.
    pub fn register(
      &self,
      tenant_id: TenantId,
      raw_eml: &[u8],
    ) -> WorkerResult<(Box<str>, TransientEmailRawGuard)> {
      let mut inner = self.inner.borrow_mut();
      if inner.map.len() >= MAX_TRANSIENT_EMAIL_RAW_ENTRIES {
        return Err(WorkerErr::EmailDenied(Box::from(
          "too many active transient email streams",
        )));
      }
      if inner.total_bytes.saturating_add(raw_eml.len()) > MAX_TRANSIENT_EMAIL_RAW_TOTAL_BYTES {
        return Err(WorkerErr::BodyTooLarge {
          limit: MAX_TRANSIENT_EMAIL_RAW_TOTAL_BYTES,
        });
      }
      inner.next_seq = inner.next_seq.wrapping_add(1).max(1);
      let key: Box<str> = format!(
        "{TRANSIENT_EMAIL_RAW_PREFIX}{}/{}",
        tenant_id.get(),
        inner.next_seq
      )
      .into_boxed_str();
      let raw: Rc<[u8]> = Rc::from(raw_eml);
      inner.total_bytes = inner.total_bytes.saturating_add(raw.len());
      inner
        .map
        .insert(key.clone(), TransientEmailRawEntry { tenant_id, raw });
      Ok((
        key.clone(),
        TransientEmailRawGuard {
          inner: Rc::clone(&self.inner),
          key,
        },
      ))
    }

    /// Reads a bounded `[offset, offset + len)` slice from an active transient email payload.
    pub fn read_chunk(
      &self,
      blob: &EmailBlobRef,
      offset: u64,
      len: usize,
    ) -> WorkerResult<Vec<u8>> {
      if len > MAX_TRANSIENT_EMAIL_CHUNK_BYTES {
        return Err(WorkerErr::BodyTooLarge {
          limit: MAX_TRANSIENT_EMAIL_CHUNK_BYTES,
        });
      }
      let inner = self.inner.borrow();
      let Some(entry) = inner.map.get(blob.object_key.as_ref()) else {
        return Err(WorkerErr::EmailDenied(Box::from(
          "transient email raw stream expired",
        )));
      };
      if entry.tenant_id != blob.tenant_id {
        return Err(WorkerErr::EmailDenied(Box::from(
          "email blob tenant mismatch",
        )));
      }
      if blob.len != entry.raw.len() as u64 {
        return Err(WorkerErr::EmailDenied(Box::from(
          "email blob length mismatch",
        )));
      }
      let start = usize::try_from(offset)
        .map_err(|_| WorkerErr::EmailDenied(Box::from("offset out of range")))?;
      let end = start
        .checked_add(len)
        .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range overflow")))?;
      if end > entry.raw.len() {
        return Err(WorkerErr::EmailDenied(Box::from(
          "range outside raw message",
        )));
      }
      Ok(entry.raw[start..end].to_vec())
    }
  }
}

#[cfg(feature = "role-sql")]
mod sql_host {
  use core::{cell::RefCell, num::NonZeroU64, time::Duration};
  use std::rc::Rc;

  use anydb_base::OrgId;
  #[cfg(feature = "mail_send")]
  use anydb_mail_core::MailEmailBinding;
  use anydb_pg_engine::EngineCtx;
  use anydb_spi_kv::KvStore;
  use anydb_spi_obj::{ObjStore, ObjStreamStore};
  use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi, TriggerCtx};
  #[cfg(feature = "mail_send")]
  use anydb_spi_type::EngineId;
  use anydb_spi_type::{DatabaseId, PrincipalId, TenantId};
  #[cfg(feature = "mail_send")]
  use anydb_spi_worker::BindingScope;
  use anydb_spi_worker::{
    BucketBindingSpec, DbBindingSpec, EmailBinding, EmailBindingSpec, EmailBlobRef, FetchHost,
    OutboundEmailReq, OutboundEmailRes, SocketHost, ValkeyCmd, ValkeyHost, ValkeyValue,
    WorkerBundle, WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
  };
  #[cfg(feature = "mail_send")]
  use anydb_tenant::ResourceRecord;
  use anydb_tenant::TenantPlane;
  #[cfg(feature = "mail_send")]
  use anydb_worker_host::EmailHostAdapter;
  use anydb_worker_host::HioSocketStream;
  use ihash::{HashMap, HashMapExt};

  #[cfg(feature = "mail_send")]
  use super::mail_raw::TransientEmailRawStore;
  use super::{
    GenericObjBinding, GenericWorkerHost, HostOpGate, ServerSqlBinding, sql::clear_session_pool,
  };
  #[cfg(feature = "mail_send")]
  use crate::service::mail_email_binding;

  /// SQL, bucket-spec, and email bindings resolved for the active bundle.
  struct SqlBindings {
    #[cfg(feature = "mail_send")]
    tenant_id: TenantId,
    db: HashMap<Box<str>, DbBindingSpec>,
    resolved_id: RefCell<HashMap<Box<str>, SessionIdentity>>,
    bucket_spec_li: Vec<BucketBindingSpec>,
    email: HashMap<Box<str>, EmailBindingSpec>,
  }

  struct SessionPoolDrop(Rc<HostOpGate>);

  impl Drop for SessionPoolDrop {
    fn drop(&mut self) {
      clear_session_pool(Rc::as_ptr(&self.0) as usize);
    }
  }

  /// Per-core `!Send` host used by one server worker runtime.
  pub struct ServerWorkerHost<
    B: KvStore + Clone + 'static,
    O: ObjStore + Clone + 'static,
    P: TenantPlaneSpi + 'static = TenantPlane<B>,
  > {
    engine: Rc<EngineCtx<B, P>>,
    core: GenericWorkerHost<B, O>,
    active_sql: RefCell<Option<SqlBindings>>,
    #[cfg(feature = "mail_send")]
    transient_raw: TransientEmailRawStore,
    op_gate: Rc<HostOpGate>,
    _pool_drop: SessionPoolDrop,
  }

  /// Per-binding object handle returned by [`ServerWorkerHost::obj_binding`].
  pub type ServerObjBinding<'a, B, O> = GenericObjBinding<'a, B, O>;

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>
    ServerWorkerHost<B, O, TenantPlane<B>>
  {
    /// Builds a host for one worker core from its engine, object backend, and bindings.
    pub fn new(
      engine: Rc<EngineCtx<B, TenantPlane<B>>>,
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
      engine: Rc<EngineCtx<B, TenantPlane<B>>>,
      obj: O,
      db_binding_li: &[DbBindingSpec],
      bucket_binding_li: &[BucketBindingSpec],
      op_gate: Rc<HostOpGate>,
    ) -> WorkerResult<Self> {
      let init_tid = db_binding_li
        .first()
        .map(|s| s.tenant_id)
        .or_else(|| bucket_binding_li.first().map(|s| s.tenant_id));
      if let Some(tid) = init_tid
        && (db_binding_li.iter().any(|s| s.tenant_id != tid)
          || bucket_binding_li.iter().any(|s| s.tenant_id != tid))
      {
        return Err(WorkerErr::Bundle(Box::from(
          "initial ServerWorkerHost bindings must share one tenant",
        )));
      }
      let core = GenericWorkerHost::with_initial_buckets(
        Rc::clone(engine.tenant_plane()),
        obj,
        init_tid,
        bucket_binding_li,
        Rc::clone(&op_gate),
      )?;
      let active_sql = init_tid.map(|tid| {
        #[cfg(not(feature = "mail_send"))]
        let _ = tid;
        SqlBindings {
          #[cfg(feature = "mail_send")]
          tenant_id: tid,
          db: db_binding_li
            .iter()
            .map(|s| (s.binding.clone(), s.clone()))
            .collect(),
          resolved_id: RefCell::new(HashMap::new()),
          bucket_spec_li: bucket_binding_li.to_vec(),
          email: HashMap::new(),
        }
      });
      let pool_drop = SessionPoolDrop(Rc::clone(&op_gate));
      Ok(Self {
        engine,
        core,
        active_sql: RefCell::new(active_sql),
        #[cfg(feature = "mail_send")]
        transient_raw: TransientEmailRawStore::default(),
        op_gate,
        _pool_drop: pool_drop,
      })
    }

    /// Enables [`ObjStreamStore::put_stream`] backing on object bindings of this host.
    #[must_use]
    pub fn with_stream_store(mut self) -> Self
    where
      O: ObjStreamStore + Clone + 'static,
    {
      self.core = self.core.with_stream_store();
      self
    }

    /// Borrows the unified per-core binding gate shared with the generic core host.
    #[inline]
    #[must_use]
    pub fn scoped_gate(&self) -> &Rc<super::ScopedBindingGate<B>> {
      self.core.scoped_gate()
    }

    /// Returns the count of bindings stored for the currently active bundle.
    #[inline]
    #[must_use]
    pub fn active_binding_cnt(&self) -> usize {
      let sql_cnt = self
        .active_sql
        .borrow()
        .as_ref()
        .map_or(0, |b| b.db.len() + b.bucket_spec_li.len() + b.email.len());
      sql_cnt + self.core.active_binding_cnt()
    }

    /// Sets the causal context and commit timestamp of the active invocation.
    pub fn set_trigger_ctx(&self, ctx: TriggerCtx, ts_ms: u64) {
      self.core.set_trigger_ctx(ctx, ts_ms);
    }

    /// Atomically replaces the active bundle's SQL and object bindings (`O(1)` memory).
    pub fn prepare_bundle(&self, bundle: &WorkerBundle) -> WorkerResult<()> {
      #[cfg(feature = "mail_send")]
      let tid = bundle.path.tenant_id;
      // Reject a bad object scope before publishing either half of the bundle.
      self.core.prepare_bundle(bundle)?;
      let next_sql = SqlBindings {
        #[cfg(feature = "mail_send")]
        tenant_id: tid,
        db: bundle
          .db_binding_li
          .iter()
          .map(|s| (s.binding.clone(), s.clone()))
          .collect(),
        resolved_id: RefCell::new(HashMap::new()),
        bucket_spec_li: bundle.bucket_binding_li.clone(),
        email: bundle
          .email_binding_li
          .iter()
          .map(|s| (s.binding.clone(), s.clone()))
          .collect(),
      };
      clear_session_pool(Rc::as_ptr(&self.op_gate) as usize);
      *self.active_sql.borrow_mut() = Some(next_sql);
      Ok(())
    }

    fn binding_identity(&self, binding: &str) -> WorkerResult<(bool, SessionIdentity)> {
      let spec = {
        let active = self.active_sql.borrow();
        let Some(bindings) = active.as_ref() else {
          return Err(WorkerErr::Db(
            format!("unknown db binding `{binding}`").into(),
          ));
        };
        let Some(spec) = bindings.db.get(binding) else {
          return Err(WorkerErr::Db(
            format!("unknown db binding `{binding}`").into(),
          ));
        };
        if let Some(identity) = bindings.resolved_id.borrow().get(binding) {
          return Ok((spec.read_only, identity.clone()));
        }
        spec.clone()
      };
      let identity = self.resolve_identity(&spec)?;
      if let Some(bindings) = self.active_sql.borrow().as_ref() {
        bindings
          .resolved_id
          .borrow_mut()
          .insert(Box::from(binding), identity.clone());
      }
      Ok((spec.read_only, identity))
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
    ) -> WorkerResult<EmailHostAdapter<MailEmailBinding<B, O>, B>> {
      let (bundle_buckets, email_bindings) = {
        let active = self.active_sql.borrow();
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
          _ => (
            bindings.bucket_spec_li.clone(),
            bindings.email.values().cloned().collect::<Vec<_>>(),
          ),
        }
      };
      let bucket_resource_id = self
        .resolve_mail_bucket_resource_id(tenant_id, &bundle_buckets)
        .await?;
      let inner = mail_email_binding(
        self.engine.backend.clone(),
        self.core.obj().clone(),
        tenant_id,
        bucket_resource_id,
      )
      .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))?;
      Ok(EmailHostAdapter::new(
        inner,
        self.engine.backend.clone(),
        tenant_id,
        email_bindings,
      ))
    }
  }

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> FetchHost
    for ServerWorkerHost<B, O, TenantPlane<B>>
  {
    async fn fetch(
      &self,
      req: WorkerReq,
      timeout: Duration,
      max_res_byte: usize,
    ) -> WorkerResult<WorkerRes> {
      self.core.fetch(req, timeout, max_res_byte).await
    }
  }

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> SocketHost
    for ServerWorkerHost<B, O, TenantPlane<B>>
  {
    type Stream = HioSocketStream;

    async fn connect_tcp(
      &self,
      host: &str,
      port: u16,
      timeout: Duration,
    ) -> WorkerResult<Self::Stream> {
      self.core.connect_tcp(host, port, timeout).await
    }

    async fn connect_tls(
      &self,
      host: &str,
      port: u16,
      timeout: Duration,
    ) -> WorkerResult<Self::Stream> {
      self.core.connect_tls(host, port, timeout).await
    }
  }

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerHost
    for ServerWorkerHost<B, O, TenantPlane<B>>
  {
    type Obj<'a> = ServerObjBinding<'a, B, O>;
    type Sql<'a> = ServerSqlBinding<B, TenantPlane<B>>;

    fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
      self.core.obj_binding(binding)
    }

    fn sql_binding(&self, binding: &str) -> WorkerResult<Self::Sql<'_>> {
      let (read_only, identity) = self.binding_identity(binding)?;
      Ok(ServerSqlBinding {
        engine: Rc::clone(&self.engine),
        identity,
        read_only,
        op_gate: Rc::clone(&self.op_gate),
        trigger_ctx: self.core.trigger_ctx(),
      })
    }
  }

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ValkeyHost
    for ServerWorkerHost<B, O, TenantPlane<B>>
  {
    async fn valkey_exec(&self, binding: &str, cmd: &ValkeyCmd) -> WorkerResult<ValkeyValue> {
      self.core.valkey_exec(binding, cmd).await
    }

    async fn valkey_pipeline(
      &self,
      binding: &str,
      cmd_li: &[ValkeyCmd],
    ) -> WorkerResult<Vec<ValkeyValue>> {
      self.core.valkey_pipeline(binding, cmd_li).await
    }

    async fn valkey_exec_raw_into(
      &self,
      binding: &str,
      req_frame: &[u8],
      out: &mut Vec<u8>,
    ) -> WorkerResult<()> {
      self
        .core
        .valkey_exec_raw_into(binding, req_frame, out)
        .await
    }
  }

  impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> EmailBinding
    for ServerWorkerHost<B, O, TenantPlane<B>>
  {
    async fn send_email(
      &self,
      binding: &str,
      req: OutboundEmailReq,
      ctx: TriggerCtx,
    ) -> WorkerResult<OutboundEmailRes> {
      #[cfg(feature = "mail_send")]
      {
        let tenant = self
          .active_sql
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active tenant for email binding")))?;
        let scope = BindingScope::new(binding, tenant, false);
        let ticket = self
          .core
          .scoped_gate()
          .enter_scope(&scope, EngineId::MAIL, true)
          .await?;
        let bytes = req.body.len() as u64;
        let res = self
          .resolve_mail_binding(tenant, Some(binding))
          .await?
          .send_email(binding, req, ctx)
          .await?;
        ticket.meter(self.core.scoped_gate(), 1, bytes);
        Ok(res)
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
      #[cfg(feature = "mail_send")]
      {
        let active = self
          .active_sql
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active tenant for email blob")))?;
        if blob.tenant_id != active {
          return Err(WorkerErr::EmailDenied(Box::from(
            "email blob tenant mismatch",
          )));
        }
        let scope = BindingScope::new("email", active, false);
        let ticket = self
          .core
          .scoped_gate()
          .enter_scope(&scope, EngineId::MAIL, false)
          .await?;
        let bytes = if TransientEmailRawStore::is_transient_key(&blob.object_key) {
          self.transient_raw.read_chunk(blob, offset, len)?
        } else {
          self
            .resolve_mail_binding(active, None)
            .await?
            .read_email_raw(blob, offset, len)
            .await?
        };
        ticket.meter(self.core.scoped_gate(), 1, bytes.len() as u64);
        Ok(bytes)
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
      #[cfg(feature = "mail_send")]
      {
        let active = self
          .active_sql
          .borrow()
          .as_ref()
          .map(|b| b.tenant_id)
          .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active bundle for email account")))?;
        if active != tenant_id {
          return Err(WorkerErr::EmailDenied(Box::from(
            "email account tenant mismatch",
          )));
        }
        let scope = BindingScope::new("email", tenant_id, false);
        let ticket = self
          .core
          .scoped_gate()
          .enter_scope(&scope, EngineId::MAIL, true)
          .await?;
        let id = self
          .resolve_mail_binding(tenant_id, None)
          .await?
          .create_account(tenant_id, address)
          .await?;
        ticket.meter(self.core.scoped_gate(), 1, address.len() as u64);
        Ok(id)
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
