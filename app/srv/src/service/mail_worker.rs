//! Embedded workerd inbound email handler bridging SMTP `DATA` to `WorkerdEngine::call_email`.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  result::Result as StdResult,
  time::Duration,
};
use std::rc::Rc;

use anydb_mail_core::MailEmailBinding;
use anydb_mail_server::InboundWorkerSpi;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  BundleLoader, EmailBinding, EmailBindingSpec, EmailBlobRef, FetchHost, FnPath,
  InboundEmailAction, InboundEmailEvent, OutboundEmailReq, OutboundEmailRes, SocketHost,
  WorkerBundle, WorkerErr, WorkerHost, WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_host::{EmailHostAdapter, HioSocketStream};
use anydb_worker_workerd::WorkerdEngine;
use hio_sync::{Mutex, Notify};

use crate::{
  role::{DEFAULT_WORKER_MAX_WORKERS, DEFAULT_WORKER_MEM_LIMIT_MB},
  service::mail_email_binding,
  worker_deploy::WorkerDeployService,
  worker_host::{
    GenericObjBinding, GenericWorkerHost, HostOpGate, HostOpGuard, TransientEmailRawGuard,
    TransientEmailRawStore,
  },
};

type InboundFuture<'a> =
  Pin<Box<dyn Future<Output = StdResult<Option<InboundEmailAction>, WorkerErr>> + 'a>>;

struct ActiveEmailScope {
  tenant_id: TenantId,
  email_bindings: Vec<EmailBindingSpec>,
}

struct MailInboundWorkerHost<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  generic: GenericWorkerHost<B, O>,
  backend: B,
  bucket_resource_id: u64,
  transient_raw: TransientEmailRawStore,
  active_email: RefCell<Option<ActiveEmailScope>>,
}

struct EmailScopeGuard<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  host: &'a MailInboundWorkerHost<B, O>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop
  for EmailScopeGuard<'_, B, O>
{
  fn drop(&mut self) {
    *self.host.active_email.borrow_mut() = None;
    self.host.generic.set_trigger_ctx(TriggerCtx::new(0), 0);
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> MailInboundWorkerHost<B, O> {
  fn new(backend: B, obj: O, bucket_resource_id: u64) -> WorkerResult<Self> {
    let op_gate = Rc::new(HostOpGate::default());
    let generic = GenericWorkerHost::from_kv(backend.clone(), obj, op_gate)?;
    Ok(Self {
      generic,
      backend,
      bucket_resource_id,
      transient_raw: TransientEmailRawStore::default(),
      active_email: RefCell::new(None),
    })
  }

  fn prepare_invocation(
    &self,
    bundle: &WorkerBundle,
    ctx: TriggerCtx,
  ) -> WorkerResult<EmailScopeGuard<'_, B, O>> {
    self.generic.prepare_bundle(bundle)?;
    self.generic.set_trigger_ctx(ctx, 0);
    *self.active_email.borrow_mut() = Some(ActiveEmailScope {
      tenant_id: bundle.path.tenant_id,
      email_bindings: bundle.email_binding_li.clone(),
    });
    Ok(EmailScopeGuard { host: self })
  }

  fn register_transient_raw(
    &self,
    tenant_id: TenantId,
    raw_eml: &[u8],
  ) -> WorkerResult<(Box<str>, TransientEmailRawGuard)> {
    self.transient_raw.register(tenant_id, raw_eml)
  }

  fn active_email_scope(&self) -> WorkerResult<(TenantId, Vec<EmailBindingSpec>)> {
    self
      .active_email
      .borrow()
      .as_ref()
      .map(|scope| (scope.tenant_id, scope.email_bindings.clone()))
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("no active email invocation scope")))
  }

  fn email_adapter(
    &self,
    tenant_id: TenantId,
    email_bindings: Vec<EmailBindingSpec>,
  ) -> WorkerResult<EmailHostAdapter<MailEmailBinding<B, O>, B>> {
    let inner = self.mail_binding(tenant_id)?;
    Ok(EmailHostAdapter::new(
      inner,
      self.backend.clone(),
      tenant_id,
      email_bindings,
    ))
  }

  fn mail_binding(&self, tenant_id: TenantId) -> WorkerResult<MailEmailBinding<B, O>> {
    mail_email_binding(
      self.backend.clone(),
      self.generic.obj().clone(),
      tenant_id,
      self.bucket_resource_id,
    )
    .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> FetchHost
  for MailInboundWorkerHost<B, O>
{
  async fn fetch(
    &self,
    req: WorkerReq,
    timeout: Duration,
    max_res_byte: usize,
  ) -> WorkerResult<WorkerRes> {
    self.generic.fetch(req, timeout, max_res_byte).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> SocketHost
  for MailInboundWorkerHost<B, O>
{
  type Stream = HioSocketStream;

  async fn connect_tcp(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    self.generic.connect_tcp(host, port, timeout).await
  }

  async fn connect_tls(
    &self,
    host: &str,
    port: u16,
    timeout: Duration,
  ) -> WorkerResult<Self::Stream> {
    self.generic.connect_tls(host, port, timeout).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerHost
  for MailInboundWorkerHost<B, O>
{
  type Obj<'a> = GenericObjBinding<'a, B, O>;
  type Sql<'a> = <GenericWorkerHost<B, O> as WorkerHost>::Sql<'a>;

  fn obj_binding(&self, binding: &str) -> WorkerResult<Self::Obj<'_>> {
    self.generic.obj_binding(binding)
  }

  fn sql_binding(&self, binding: &str) -> WorkerResult<Self::Sql<'_>> {
    self.generic.sql_binding(binding)
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> EmailBinding
  for MailInboundWorkerHost<B, O>
{
  async fn send_email(
    &self,
    binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let _guard = HostOpGuard::enter(self.generic.op_gate());
    let (tenant_id, email_bindings) = self.active_email_scope()?;
    self
      .email_adapter(tenant_id, email_bindings)?
      .send_email(binding, req, ctx)
      .await
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    let _guard = HostOpGuard::enter(self.generic.op_gate());
    let (active, email_bindings) = self.active_email_scope()?;
    if blob.tenant_id != active {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email blob tenant mismatch",
      )));
    }
    if TransientEmailRawStore::is_transient_key(&blob.object_key) {
      return self.transient_raw.read_chunk(blob, offset, len);
    }
    self
      .email_adapter(active, email_bindings)?
      .read_email_raw(blob, offset, len)
      .await
  }

  async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    let _guard = HostOpGuard::enter(self.generic.op_gate());
    let (active, email_bindings) = self.active_email_scope()?;
    if active != tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email account tenant mismatch",
      )));
    }
    self
      .email_adapter(tenant_id, email_bindings)?
      .create_account(tenant_id, address)
      .await
  }
}

const MAIL_ENGINE_MAX_CNT: usize = DEFAULT_WORKER_MAX_WORKERS;
const MAIL_ENGINE_TOTAL_BUDGET_BYTE: u64 = DEFAULT_WORKER_MEM_LIMIT_MB * 1024 * 1024;
const MAIL_ENGINE_BUDGET_BYTE: u64 = MAIL_ENGINE_TOTAL_BUDGET_BYTE / MAIL_ENGINE_MAX_CNT as u64;

struct WorkerdMailCore<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  // Drop engine before host so C++ HostBridge callbacks tear down cleanly.
  engine: WorkerdEngine<MailInboundWorkerHost<B, O>>,
  host: Box<MailInboundWorkerHost<B, O>>,
}

struct CoreLease<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  worker: &'a WorkerdMailWorker<B, O>,
  core: Option<WorkerdMailCore<B, O>>,
  reusable: Cell<bool>,
}

impl<'a, B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> CoreLease<'a, B, O> {
  fn new(worker: &'a WorkerdMailWorker<B, O>, core: WorkerdMailCore<B, O>) -> Self {
    Self {
      worker,
      core: Some(core),
      reusable: Cell::new(true),
    }
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> Drop for CoreLease<'_, B, O> {
  fn drop(&mut self) {
    let Some(core) = self.core.take() else {
      return;
    };
    let mut core = Some(core);
    if self.reusable.get()
      && let Ok(mut idle) = self.worker.idle.try_lock()
      && idle.is_none()
    {
      *idle = core.take();
      self.worker.wait_wake.notify_one();
      return;
    }
    drop(core);
    self.worker.release_slot();
  }
}

struct WorkerdMailWorker<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  backend: B,
  obj: O,
  bucket_resource_id: u64,
  loader: WorkerDeployService<B, O>,
  idle: Mutex<Option<WorkerdMailCore<B, O>>>,
  live_cnt: Cell<usize>,
  wait_wake: Notify,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerdMailWorker<B, O> {
  fn build_core(&self) -> WorkerResult<WorkerdMailCore<B, O>> {
    let host = Box::new(MailInboundWorkerHost::new(
      self.backend.clone(),
      self.obj.clone(),
      self.bucket_resource_id,
    )?);
    let engine = WorkerdEngine::new_with_email(
      host.as_ref(),
      MAIL_ENGINE_BUDGET_BYTE,
      DEFAULT_WORKER_MAX_WORKERS,
    )?;
    Ok(WorkerdMailCore { engine, host })
  }

  fn release_slot(&self) {
    let live = self.live_cnt.get();
    self.live_cnt.set(live.saturating_sub(1));
    self.wait_wake.notify_one();
  }

  async fn checkout(&self) -> WorkerResult<CoreLease<'_, B, O>> {
    loop {
      let notified = self.wait_wake.notified();
      let need_build = {
        let mut idle = self.idle.lock().await;
        if let Some(core) = idle.take() {
          return Ok(CoreLease::new(self, core));
        }
        let live = self.live_cnt.get();
        if live < MAIL_ENGINE_MAX_CNT {
          self.live_cnt.set(live + 1);
          true
        } else {
          false
        }
      };
      if need_build {
        return match self.build_core() {
          Ok(core) => Ok(CoreLease::new(self, core)),
          Err(err) => {
            self.release_slot();
            Err(err)
          }
        };
      }
      notified.await;
    }
  }

  async fn eval_inbound(
    &self,
    target: &str,
    event: &InboundEmailEvent,
    raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    if target.trim().is_empty() {
      return Ok(None);
    }
    let mut path = FnPath::parse_single(event.tenant_id, target, None)?;
    let Some(manifest) = self
      .loader
      .load_current(path.tenant_id.get(), &path.module)
      .await
      .map_err(|err| WorkerErr::Engine(err.into_boxed_str()))?
    else {
      return Ok(None);
    };
    path.version = Some(manifest.etag_str().into_boxed_str());
    let bundle = self.loader.load_bundle(&path).await?;

    let mut lease = self.checkout().await?;
    let Some(core) = lease.core.as_mut() else {
      return Err(WorkerErr::Engine(Box::from(
        "mail worker lease missing after checkout",
      )));
    };
    let WorkerdMailCore { engine, host } = core;
    let _scope_guard = host.prepare_invocation(
      &bundle,
      TriggerCtx {
        trace_id: event.trace_id,
        hop_depth: event.hop_depth,
      },
    )?;
    let (_raw_guard, effective_event) =
      if TransientEmailRawStore::is_transient_key(&event.blob.object_key) {
        (None, None)
      } else if !raw_eml.is_empty() || event.blob.object_key.is_empty() {
        let (key, guard) = host.register_transient_raw(event.tenant_id, raw_eml)?;
        let mut cloned = event.clone();
        cloned.blob.object_key = key;
        cloned.blob.len = raw_eml.len() as u64;
        cloned.raw_size_byte = raw_eml.len() as u64;
        (Some(guard), Some(cloned))
      } else {
        (None, None)
      };
    let event_ref = effective_event.as_ref().unwrap_or(event);
    lease.reusable.set(false);
    let res = engine.call_email(&bundle, event_ref, host.as_ref()).await;
    lease.reusable.set(true);
    Ok(Some(res?))
  }
}

trait ErasedInboundWorker {
  fn call<'a>(
    &'a self,
    target: &'a str,
    event: &'a InboundEmailEvent,
    raw_eml: &'a [u8],
  ) -> InboundFuture<'a>;
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> ErasedInboundWorker
  for WorkerdMailWorker<B, O>
{
  fn call<'a>(
    &'a self,
    target: &'a str,
    event: &'a InboundEmailEvent,
    raw_eml: &'a [u8],
  ) -> InboundFuture<'a> {
    Box::pin(self.eval_inbound(target, event, raw_eml))
  }
}

/// Type-erased per-core inbound email worker handler bridging `MailServer` to `WorkerdEngine`.
#[derive(Clone)]
pub struct DynInboundWorker(Rc<dyn ErasedInboundWorker>);

impl InboundWorkerSpi for DynInboundWorker {
  async fn handle_inbound_email(
    &self,
    target: &str,
    event: &InboundEmailEvent,
    raw_eml: &[u8],
  ) -> StdResult<Option<InboundEmailAction>, WorkerErr> {
    self.0.call(target, event, raw_eml).await
  }
}

/// Builds a lazy per-core `InboundWorkerSpi` backed by embedded `WorkerdEngine::call_email`.
pub fn workerd_inbound_worker<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static>(
  backend: B,
  obj: O,
  bucket_resource_id: u64,
) -> DynInboundWorker {
  let loader = WorkerDeployService::new(backend.clone(), obj.clone());
  DynInboundWorker(Rc::new(WorkerdMailWorker {
    backend,
    obj,
    bucket_resource_id,
    loader,
    idle: Mutex::new(None),
    live_cnt: Cell::new(0),
    wait_wake: Notify::new(),
  }))
}
