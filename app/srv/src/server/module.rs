//! Protocol module listener interfaces and preloaded service dispatch (`P02` + `IF15` + `IF49`).

#[cfg(feature = "role-sql")]
use core::cell::Cell;
use core::{cell::RefCell, future::Future};
use std::rc::Rc;

#[cfg(feature = "mail_send")]
use anydb_mail_core::DkimKeyring;
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::ServerModuleSet;
use anydb_spi_type::EngineId;
use hio_conn::CoreStat as ServerStat;
use sd_reload::DrainGate;

#[cfg(feature = "mail_send")]
use crate::admin::MailDkimEnsureRx;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::config::OptionalNtText;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::error::Error;
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::AdminMailInitCfg;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::{self, PreloadedServices, PreloadedSpawnOpt};
use crate::{
  config::DaemonCfg,
  error::Result,
  server::{bootstrap::ListenerHandle, scope::ModuleScope},
};

/// Protocol service flags extracted from a compile-time [`ServerModuleSet`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModuleServiceMask {
  /// Whether DNS module listeners are enabled by the module set.
  pub dns: bool,
  /// Whether mail module listeners are enabled by the module set.
  pub mail: bool,
}

impl ModuleServiceMask {
  /// Projects compiled module availability from `set`.
  #[must_use]
  pub fn from_set<M: ServerModuleSet>(set: &M) -> Self {
    Self {
      dns: cfg!(feature = "dns") && set.contains_engine(EngineId::DNS),
      mail: cfg!(feature = "mail_send") && set.contains_engine(EngineId::MAIL),
    }
  }

  /// Enables every non-PostgreSQL protocol service compiled into this binary.
  #[must_use]
  pub const fn all_compiled() -> Self {
    Self {
      dns: cfg!(feature = "dns"),
      mail: cfg!(feature = "mail_send"),
    }
  }
}

impl Default for ModuleServiceMask {
  #[inline]
  fn default() -> Self {
    Self::all_compiled()
  }
}

/// Borrowed core state shared by every module listener of one worker.
pub struct ModuleCoreCtx<'a, B: KvStore + Clone + 'static> {
  /// Daemon configuration.
  pub cfg: &'a DaemonCfg,
  /// Worker storage backend shared with protocol services.
  pub backend: &'a B,
  /// Module scope of this event loop.
  pub scope: &'a ModuleScope,
  /// Cluster node identifier.
  pub node_id: u32,
  /// Zero-based worker core index.
  pub core_id: u32,
  /// Shutdown latch of this worker core.
  pub stop: &'a Shutdown,
  /// Per-listener connection counters.
  pub stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
}

/// Spawns the listeners of every non-PostgreSQL engine enabled in a build.
pub trait ModuleListener {
  /// Binds the module listeners of one worker core.
  fn spawn_li<'a, B: KvStore + CdcSource + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a;

  /// Binds the module listeners of one worker core with an explicit object backend (`IF49`).
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  fn spawn_li_with_obj<
    'a,
    B: KvStore + CdcSource + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
    obj: Option<O>,
  ) -> impl Future<Output = Result<Vec<ListenerHandle>>> + 'a {
    async move {
      let _ = obj;
      self.spawn_li(ctx).await
    }
  }

  /// Attaches an optional DKIM ensure receiver on core 0.
  #[cfg(feature = "mail_send")]
  fn attach_mail_dkim_rx(&mut self, _rx: MailDkimEnsureRx) -> bool {
    false
  }

  /// Clears any DKIM ensure receiver on secondary worker clones.
  #[cfg(feature = "mail_send")]
  fn clear_mail_dkim_rx(&mut self) {}

  /// Shared DKIM master keyring loaded on the boot thread, when available.
  #[cfg(feature = "mail_send")]
  fn dkim_keyring(&self) -> Option<DkimKeyring> {
    None
  }
}

/// Production module listener assembly driven by [`ServerModuleSet`] registration.
#[derive(Debug, Clone, Default)]
pub struct RealModuleListener {
  mask: ModuleServiceMask,
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  preloaded: Option<PreloadedServices>,
}

impl RealModuleListener {
  /// Creates a module listener restricted to engines present in `set`.
  #[must_use]
  pub fn from_set<M: ServerModuleSet>(set: &M) -> Self {
    Self::with_mask(ModuleServiceMask::from_set(set))
  }

  /// Creates a module listener with an explicit service mask.
  #[must_use]
  pub const fn with_mask(mask: ModuleServiceMask) -> Self {
    Self {
      mask,
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      preloaded: None,
    }
  }

  /// Configured service mask of this module listener.
  #[must_use]
  pub const fn mask(&self) -> ModuleServiceMask {
    self.mask
  }

  /// Attaches boot-thread preloaded service configs so event loops avoid sync `std::fs`.
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  #[must_use]
  pub fn with_preloaded(mut self, preloaded: PreloadedServices) -> Self {
    self.preloaded = Some(preloaded);
    self
  }

  /// Returns `AdminMailInitCfg` derived from preloaded `dns.nt` / `mail.nt` configs.
  #[cfg(feature = "mail_send")]
  #[must_use]
  pub fn admin_mail_init_cfg<O>(&self, obj: Option<O>) -> AdminMailInitCfg<O> {
    service::admin_mail_init_from_preloaded(self.preloaded.as_ref(), obj)
  }

  #[cfg(any(feature = "dns", feature = "mail_send"))]
  async fn load_preloaded(&self, cfg: &DaemonCfg) -> Result<PreloadedServices> {
    let (owned_dir, dns, mail, dns_nt, mail_nt, scanned) = (
      cfg.conf_dir.clone(),
      self.mask.dns,
      self.mask.mail,
      cfg.dir_services.dns_nt.clone(),
      cfg.dir_services.mail_nt.clone(),
      cfg.dir_services.dir_text_snapshot,
    );
    hio_exec::spawn_blocking(move || {
      PreloadedServices::load_with_snapshot(
        &owned_dir,
        dns,
        mail,
        OptionalNtText::from_option(dns_nt.as_deref(), scanned),
        OptionalNtText::from_option(mail_nt.as_deref(), scanned),
      )
    })
    .await
    .map_err(|err| Error::Server(format!("service config preload task failed: {err}")))?
  }

  pub(crate) async fn spawn_li_gated<'a, B: KvStore + CdcSource + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
    drain_gate: Option<&DrainGate>,
  ) -> Result<Vec<ListenerHandle>> {
    #[cfg(all(feature = "dns", not(feature = "mail_send")))]
    {
      let loaded;
      let pre = match &self.preloaded {
        Some(pre) => pre,
        None => {
          loaded = self.load_preloaded(ctx.cfg).await?;
          &loaded
        }
      };
      service::spawn_core_services_preloaded(
        ctx.backend.clone(),
        ctx.stop,
        PreloadedSpawnOpt {
          preloaded: pre,
          enable_dns: self.mask.dns,
          enable_mail: self.mask.mail,
          gate: drain_gate,
        },
      )
    }
    #[cfg(not(all(feature = "dns", not(feature = "mail_send"))))]
    {
      let _ = (&ctx, self.mask, drain_gate);
      Ok(Vec::new())
    }
  }

  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  pub(crate) async fn spawn_li_with_obj_gated<
    'a,
    B: KvStore + CdcSource + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
    obj: Option<O>,
    drain_gate: Option<&DrainGate>,
  ) -> Result<Vec<ListenerHandle>> {
    #[cfg(feature = "mail_send")]
    {
      let loaded;
      let pre = match &self.preloaded {
        Some(pre) => pre,
        None => {
          loaded = self.load_preloaded(ctx.cfg).await?;
          &loaded
        }
      };
      service::spawn_core_services_preloaded_on_core(
        ctx.backend.clone(),
        obj,
        ctx.stop,
        PreloadedSpawnOpt {
          preloaded: pre,
          enable_dns: self.mask.dns,
          enable_mail: self.mask.mail,
          gate: drain_gate,
        },
        ctx.core_id,
      )
    }
    #[cfg(all(feature = "dns", not(feature = "mail_send")))]
    {
      let _ = obj;
      let loaded;
      let pre = match &self.preloaded {
        Some(pre) => pre,
        None => {
          loaded = self.load_preloaded(ctx.cfg).await?;
          &loaded
        }
      };
      service::spawn_core_services_preloaded(
        ctx.backend.clone(),
        ctx.stop,
        PreloadedSpawnOpt {
          preloaded: pre,
          enable_dns: self.mask.dns,
          enable_mail: self.mask.mail,
          gate: drain_gate,
        },
      )
    }
    #[cfg(not(any(feature = "dns", feature = "mail_send")))]
    {
      let _ = (&ctx, obj, self.mask, drain_gate);
      Ok(Vec::new())
    }
  }
}

impl ModuleListener for RealModuleListener {
  async fn spawn_li<'a, B: KvStore + CdcSource + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
  ) -> Result<Vec<ListenerHandle>> {
    self.spawn_li_gated(ctx, None).await
  }

  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  async fn spawn_li_with_obj<
    'a,
    B: KvStore + CdcSource + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
    obj: Option<O>,
  ) -> Result<Vec<ListenerHandle>> {
    self.spawn_li_with_obj_gated(ctx, obj, None).await
  }

  #[cfg(feature = "mail_send")]
  fn attach_mail_dkim_rx(&mut self, rx: MailDkimEnsureRx) -> bool {
    if let Some(pre) = self.preloaded.as_mut()
      && pre.mail.is_some()
    {
      pre.mail_dkim_rx = Some(rx);
      return true;
    }
    false
  }

  #[cfg(feature = "mail_send")]
  fn clear_mail_dkim_rx(&mut self) {
    if let Some(pre) = self.preloaded.as_mut() {
      pre.mail_dkim_rx = None;
    }
  }

  #[cfg(feature = "mail_send")]
  fn dkim_keyring(&self) -> Option<DkimKeyring> {
    self
      .preloaded
      .as_ref()
      .and_then(|pre| pre.dkim_keyring.clone())
  }
}

/// Per-core `!Send` listener wrapper binding a [`DrainGate`] and readiness flag.
#[cfg(feature = "role-sql")]
#[derive(Clone)]
pub(crate) struct CoreModuleListener {
  inner: RealModuleListener,
  drain_gate: Option<DrainGate>,
  bound_flag: Option<Rc<Cell<bool>>>,
}

#[cfg(feature = "role-sql")]
impl CoreModuleListener {
  pub(crate) fn new(inner: RealModuleListener) -> Self {
    Self {
      inner,
      drain_gate: None,
      bound_flag: None,
    }
  }
  pub(crate) fn with_drain_gate(mut self, gate: DrainGate) -> Self {
    self.drain_gate = Some(gate);
    self
  }
  pub(crate) fn with_bound_flag(mut self, flag: Rc<Cell<bool>>) -> Self {
    self.bound_flag = Some(flag);
    self
  }
  fn mark_bound(&self) {
    if let Some(flag) = &self.bound_flag {
      flag.set(true);
    }
  }
}

#[cfg(feature = "role-sql")]
impl ModuleListener for CoreModuleListener {
  async fn spawn_li<'a, B: KvStore + CdcSource + Clone + 'static>(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
  ) -> Result<Vec<ListenerHandle>> {
    let out = self
      .inner
      .spawn_li_gated(ctx, self.drain_gate.as_ref())
      .await?;
    self.mark_bound();
    Ok(out)
  }

  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  async fn spawn_li_with_obj<
    'a,
    B: KvStore + CdcSource + Clone + 'static,
    O: ObjStore + Clone + 'static,
  >(
    &'a self,
    ctx: ModuleCoreCtx<'a, B>,
    obj: Option<O>,
  ) -> Result<Vec<ListenerHandle>> {
    let out = self
      .inner
      .spawn_li_with_obj_gated(ctx, obj, self.drain_gate.as_ref())
      .await?;
    self.mark_bound();
    Ok(out)
  }

  #[cfg(feature = "mail_send")]
  fn attach_mail_dkim_rx(&mut self, rx: MailDkimEnsureRx) -> bool {
    self.inner.attach_mail_dkim_rx(rx)
  }

  #[cfg(feature = "mail_send")]
  fn clear_mail_dkim_rx(&mut self) {
    self.inner.clear_mail_dkim_rx();
  }

  #[cfg(feature = "mail_send")]
  fn dkim_keyring(&self) -> Option<DkimKeyring> {
    self.inner.dkim_keyring()
  }
}
