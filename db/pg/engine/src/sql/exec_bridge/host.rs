//! System-view and plugin hosts built from session state.

use core::{cell::RefCell, time::Duration};
use std::borrow::Cow;

use anydb_base::{DatabaseId, now_instant};
use anydb_pg_sysview::{
  ActivityMeta, AdvisoryRemote, BackendSignal, ClusterRuntime, ClusterSource, ReplicationMeta,
  SnapshotSource,
};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::TenantId;

use super::{host_snap::build_snapshot_source, prelude::*, *};
use crate::{
  engine::{EngineCtx, SysViewSnapKey},
  pl_host::{UdfHook, build_udf_def},
  sql::repl_pub::pub_srf_plugin_def_li,
};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> BridgeCtx<'_, B, P> {
  pub fn sys_context(&self, now_ts: i64) -> SysContext {
    let org_id = OrgId::new(self.auth.tenant_id.get());
    let role_id = RoleId::new(self.auth.principal_id.get());
    let cap_mask = if self.auth.is_superuser || self.auth.is_system {
      CapMask::from_raw(CAP_TENANT_ADMIN)
    } else {
      CapMask::from_raw(0)
    };
    let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
      org_id,
      DatabaseId::new(self.auth.db_id.get()),
      role_id,
      self.auth.db_name.as_ref(),
      self.auth.tenant_name.as_ref(),
      self.auth.principal_name.as_ref(),
    )
    .with_cap_mask(cap_mask)
    .with_superuser(self.auth.is_superuser)
    .with_login_user(self.login_role_name);
    let mut base = SysContext::new(sys_auth, now_ts, self.backend_pid)
      .with_outer_superuser(self.outer_superuser);
    if !self.guc.is_empty() {
      let mut pending: HashMap<Cow<'_, str>, (&str, &String)> =
        HashMap::with_capacity(self.guc.len());
      for (key, value) in self.guc {
        pending.insert(fold_ascii_lower(key), (key.as_str(), value));
      }
      for (existing, slot) in &mut base.setting_li {
        let key_lower = fold_ascii_lower(existing);
        if let Some((_, value)) = pending.remove(&*key_lower) {
          slot.clone_from(value);
        }
      }
      base.setting_li.reserve(pending.len());
      for (_, (key, value)) in pending {
        base.setting_li.push((key.to_owned(), value.clone()));
      }
    }
    let role_member_li = self.catalog.as_deref().map_or_else(Vec::new, |catalog| {
      catalog
        .role_member_li
        .iter()
        .map(|(grant, member)| (grant.to_string(), member.to_string()))
        .collect()
    });
    let usage = self
      .usage_snapshot
      .get_or_init(|| {
        build_usage_snapshot(self.engine, org_id, DatabaseId::new(self.auth.db_id.get()))
      })
      .clone();
    base
      .with_listening_channel_li(self.listening_channel_li.clone())
      .with_guc_sink(Rc::clone(&self.guc_update_li))
      .with_role_member_li(role_member_li)
      .with_usage(usage)
      .with_advisory_remote(Rc::new(AdvisoryRemote::new()))
      .with_sequence(Rc::clone(&self.sequence))
  }

  /// Budget applied to one blocking advisory wait.
  pub(crate) fn advisory_budget(&self) -> TimeoutBudget {
    if self.lock_timeout_ms == 0 {
      self.budget
    } else {
      let deadline = now_instant().checked_add(Duration::from_millis(self.lock_timeout_ms));
      self.budget.with_lock_deadline(deadline)
    }
  }

  /// Builds the lease-store callback of the current statement.
  pub(crate) fn advisory_call(&self) -> <EngineCtx<B, P> as EngineHooks>::Advisory {
    self.engine.advisory_call(
      OrgId::new(self.auth.tenant_id.get()),
      DatabaseId::new(self.auth.db_id.get()),
      advisory_session_of(self.backend_pid),
      self.advisory_budget(),
    )
  }

  /// Builds the sequence reservation callback of the current statement.
  pub(crate) fn sequence_refill(&self) -> <EngineCtx<B, P> as EngineHooks>::Refill {
    self.engine.sequence_refill(&self.sequence, self.budget)
  }
}

pub(crate) fn plan_uses_ext(plan: &PlanRef<'_>) -> bool {
  plan
    .node_li
    .iter()
    .any(|node| matches!(node, PlanNode::TableFunc(tf) if tf.func == TableFunc::ExtSrf))
    || plan
      .expr
      .node_li()
      .iter()
      .any(|node| matches!(node, ExprNode::FuncCall { id, .. } if *id == FuncId::ExtFunc))
}

pub(crate) fn plan_needs_sys_host(plan: &PlanRef<'_>) -> bool {
  plan.node_li.iter().any(|node| {
    matches!(node, PlanNode::SysViewScan(_))
      || matches!(node, PlanNode::ViewScan(_))
      || matches!(node, PlanNode::TableFunc(tf) if matches!(tf.func, TableFunc::ExtSrf))
  }) || plan.expr.node_li().iter().any(|node| match node {
    ExprNode::FuncCall { id, .. } if id.is_sys_func() => true,
    ExprNode::Cast { arg, to, .. } => cast_needs_sys_host(plan.expr_ty(*arg).sql_type, *to),
    _ => false,
  })
}

/// Whether a cast resolves or renders a catalog name at runtime.
fn cast_needs_sys_host(source: SqlType, to: SqlType) -> bool {
  if matches!(
    source,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  ) && matches!(
    to,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Name
      | SqlType::TextArray
      | SqlType::VarcharArray
      | SqlType::NameArray
  ) {
    return true;
  }
  matches!(
    to,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  )
}

/// Borrows `name` when already ASCII lowercase, otherwise allocates a folded copy.
fn fold_ascii_lower(name: &str) -> Cow<'_, str> {
  if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
    Cow::Owned(name.to_ascii_lowercase())
  } else {
    Cow::Borrowed(name)
  }
}

/// Live cluster runtime hook supplying volatile activity, replication, signals and org names
/// without folding them into the epoch-cached catalog snapshot.
pub(super) struct EngineClusterRuntime<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  pub(super) Rc<EngineCtx<B, P>>,
);

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ClusterSource
  for EngineClusterRuntime<B, P>
{
  fn activity_li(&self) -> Vec<ActivityMeta> {
    self.0.cluster_activity_all_li()
  }

  fn replication_li(&self) -> Vec<ReplicationMeta> {
    self.0.cluster_replication_li()
  }

  fn signal_backend(&self, request: BackendSignal) -> bool {
    self.0.cluster.signal_li.borrow_mut().push(request);
    true
  }
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> ClusterRuntime
  for EngineClusterRuntime<B, P>
{
  fn org_name(&self, org: OrgId) -> Option<String> {
    self.0.catalog.dir.borrow().org_name(org).map(str::to_owned)
  }
}

/// Advisory session identity matching the synchronous builtin facade.
pub(super) fn advisory_session_of(backend_pid: i32) -> u64 {
  u64::try_from(backend_pid.max(1)).unwrap_or(0)
}

pub(super) fn build_plugin_reg_for_query<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  udf_eval: UdfHook<'_, B, P>,
  guc: &HashMap<String, String>,
) -> Rc<RefCell<PluginRegistry>> {
  let org_id = OrgId::new(tenant_id.get());
  let scope: PluginScope = engine.plugin_scope_for_tenant(tenant_id, db_id);
  let sql_li = engine.tier2.sql_function_li(org_id, db_id);
  // Always hand the query an isolated view: `set_limit` and `SetConfigOption`
  // mutate the registry of the call context, and a clone of the shared core
  // registry would let one session's GUC escape into sibling sessions.
  let mut merged = engine.plugin.reg.borrow().scoped_view(scope);
  for def in pub_srf_plugin_def_li() {
    merged.register_func(def);
  }
  for routine in sql_li {
    merged.register_func(build_sql_udf_plugin_def(&routine, &udf_eval));
  }
  // Overlay only session values of extension-declared GUCs on the per-query
  // copy. Built-in session settings already stay visible through provider
  // settings, so cloning the whole session map would be pure overhead.
  for (key, value) in guc {
    if merged.guc_def_in(scope, key).is_some() {
      merged.set_guc(key, value.clone());
    }
  }
  Rc::new(RefCell::new(merged))
}

pub(super) fn build_sql_udf_plugin_def<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  routine: &SqlRoutine,
  udf_eval: &UdfHook<'_, B, P>,
) -> PluginFuncDef {
  build_udf_def(
    routine,
    match udf_eval {
      UdfHook::Strong(eval) => UdfHook::Strong(eval),
      UdfHook::Weak(slot) => UdfHook::Weak(Rc::clone(slot)),
    },
  )
}

pub(super) use super::sys_host::build_sys_host_if_needed_with_pl;
pub(crate) use super::sys_host::{PartSysHostReq, build_sys_host_for_part};

/// Returns an epoch-cached shared [`SnapshotSource`] for `catalog`, rebuilding
/// only when one of the governing catalog, ACL, routine, partition, or plugin epochs changed.
pub(super) fn cached_snapshot_source<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  catalog: &EmbedCatalog,
) -> PgResult<Rc<SnapshotSource>> {
  if !catalog.is_shared {
    return Ok(Rc::new(build_snapshot_source(engine, auth, catalog)?));
  }
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let (routine_epoch, part_epoch) = engine.tier2.sysview_epoch();
  let key = SysViewSnapKey {
    org_id,
    db_id,
    role_id,
    catalog_epoch: engine.db_epoch(org_id, db_id),
    acl_epoch: engine.catalog.acl.borrow().epoch(),
    routine_epoch,
    part_epoch,
    plugin_epoch: engine.plugin.host.epoch(),
  };
  if let Some(cached) = engine.catalog.sysview_snap_cache.get(&key) {
    return Ok(cached);
  }
  let built = Rc::new(build_snapshot_source(engine, auth, catalog)?);
  if let Err(err) =
    engine
      .catalog
      .sysview_snap_cache
      .insert(key, Rc::clone(&built), catalog.approx_bytes())
  {
    log::debug!("sysview snapshot cache insert skipped: {err:?}");
  }
  Ok(built)
}
