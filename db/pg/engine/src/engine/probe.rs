//! White-box engine observation handle and builtin plugin initialization.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::TableId;
use anydb_catalog::{AdvisoryLockManager, Catalog};
use anydb_exec::AutoIdCache;
use anydb_pg_sysview::SequenceState;
use anydb_plan::plan_cache::SharedPlanCache;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_core::PluginRegistry;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::KeyspaceCodec;
use anydb_store::TableStore;
use ihash::HashMap;

#[cfg(feature = "cron")]
use super::cron::{EngineCron, register_plugin as register_cron_plugin};
use super::{
  EmbedTso, EngineCtx, OrgCatalog,
  auth::{EngineAuth, register_plugin as register_auth_plugin},
  dns::{EngineDns, register_plugin as register_dns_plugin},
  mail::{EngineMail, register_plugin as register_mail_plugin},
  s3::{EngineS3, register_plugin as register_s3_plugin},
  tls_cert::{EngineTlsCert, register_plugin as register_tls_cert_plugin},
  trigger::{EngineTrigger, register_plugin as register_trigger_plugin},
};
use crate::{
  Error, Result, cluster::ClusterViewState, plugin_host::EmbedPluginHost, sql::CachedPlanEntry,
};

/// White-box observation handle over one engine's planes.
pub struct EngineProbe<'a, B: KvStore + Clone + 'static> {
  /// Resident catalog bound to this core.
  pub kv: &'a Rc<Catalog<B>>,
  /// Lazily loaded per-database catalog view of this core.
  pub dir: &'a Rc<RefCell<OrgCatalog>>,
  /// Per-core auto-increment windows.
  pub auto_id: &'a Rc<AutoIdCache<B>>,
  /// Resolved keyspace.
  pub keyspace: &'a KeyspaceCodec,
  /// Timestamp source of this core.
  pub tso: &'a EmbedTso<B>,
  /// Advisory-lease manager of this core.
  pub advisory: &'a Rc<AdvisoryLockManager<B>>,
  /// Per-core replay buffer of reserved sequence values.
  pub sequence: &'a Rc<RefCell<SequenceState>>,
  /// Cached cluster activity and replication rows.
  pub cluster_view: &'a RefCell<ClusterViewState>,
  /// Extension registry of this core.
  pub plugin_reg: &'a Rc<RefCell<PluginRegistry>>,
  /// Table stores opened by DDL and DML of this core.
  pub table_store: &'a RefCell<HashMap<TableId, TableStore>>,
  plan_cache: &'a SharedPlanCache<CachedPlanEntry>,
}

impl<B: KvStore + Clone + 'static> EngineProbe<'_, B> {
  /// Number of entries currently stored in the shared plan cache.
  #[inline]
  pub fn plan_cache_len(&self) -> usize {
    self.plan_cache.borrow().len()
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Projects the observed handles of this engine's planes.
  pub fn probe(&self) -> EngineProbe<'_, B> {
    EngineProbe {
      kv: &self.catalog.kv,
      dir: &self.catalog.dir,
      auto_id: &self.catalog.auto_id,
      keyspace: &self.store.keyspace,
      tso: &self.store.tso,
      advisory: &self.cluster.advisory,
      sequence: &self.catalog.sequence,
      cluster_view: &self.cluster.cluster_view,
      plugin_reg: &self.plugin.reg,
      table_store: &self.catalog.table_store,
      plan_cache: &self.runtime.plan_cache,
    }
  }
}

/// Registry and lifecycle host of the builtin plugin set.
type PluginPair = (Rc<RefCell<PluginRegistry>>, Rc<EmbedPluginHost>);

/// Built-in control-plane plugin backends installed into every core registry.
pub(in crate::engine) struct BuiltinControlPlugins<
  'a,
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
> {
  #[cfg(feature = "cron")]
  pub(in crate::engine) cron: &'a EngineCron<B>,
  pub(in crate::engine) mail: &'a EngineMail<B>,
  pub(in crate::engine) auth: &'a EngineAuth<P>,
  pub(in crate::engine) s3: &'a EngineS3<B>,
  pub(in crate::engine) tls_cert: &'a EngineTlsCert<B>,
  pub(in crate::engine) trigger: &'a EngineTrigger<B>,
  pub(in crate::engine) dns: &'a EngineDns<B>,
}

/// Builds the builtin plugin registry and host of one core with built-in
/// control-plane functions preinstalled.
///
/// # Errors
///
/// Returns a configuration failure when an auto-installed plugin cannot be
/// registered; a silently empty registry would hide the broken builtin set.
pub(in crate::engine) fn init_plugin_set<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  backends: BuiltinControlPlugins<'_, B, P>,
) -> Result<PluginPair> {
  let set = builtin_plugin_set();
  let mut reg = PluginRegistry::new();
  let host = EmbedPluginHost::new();
  host.configure_from_set(&set);
  set
    .populate(&mut reg)
    .map_err(|err| Error::Config(Box::new(err.to_string())))?;
  #[cfg(feature = "cron")]
  register_cron_plugin(&mut reg, backends.cron)?;
  register_mail_plugin(&mut reg, backends.mail)?;
  register_auth_plugin(&mut reg, backends.auth)?;
  register_s3_plugin(&mut reg, backends.s3)?;
  register_tls_cert_plugin(&mut reg, backends.tls_cert)?;
  register_trigger_plugin(&mut reg, backends.trigger)?;
  register_dns_plugin(&mut reg, backends.dns)?;
  Ok((Rc::new(RefCell::new(reg)), Rc::new(host)))
}
