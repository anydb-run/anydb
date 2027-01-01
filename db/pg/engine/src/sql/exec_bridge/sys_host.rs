//! System-view host builders for query execution and PL partition/UDF contexts.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_exec::SysEvalHost;
use anydb_pg_sysview::{PgSysViewProvider, SequenceState, SysContext, UsageSnapshot};
use anydb_plugin_core::PluginAbort;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{CAP_TENANT_ADMIN, CapMask, SessionIdentity, TenantPlaneSpi};
use hio_sync::AbortToken;

use super::{
  host::{EngineClusterRuntime, build_plugin_reg_for_query, plan_needs_sys_host},
  host_snap::cached_snapshot_source,
  prelude::*,
  row::build_usage_snapshot,
  *,
};
#[cfg(feature = "cron")]
use crate::engine::cron::cron_key_for;
use crate::{
  engine::EmbedCatalog,
  pl_host::{SqlUdfEval, SqlUdfReq, UdfHook},
};

/// Inputs to construct a standalone system-function host without a bridge.
pub(crate) struct PartSysHostReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(crate) engine: &'a Rc<EngineCtx<B, P>>,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) outer_superuser: bool,
  pub(crate) catalog: &'a EmbedCatalog,
  pub(crate) sequence: &'a Rc<RefCell<SequenceState>>,
  pub(crate) guc: &'a HashMap<String, String>,
  /// Session sink of staged GUC writes, when a live statement owns the host.
  pub(crate) guc_update_li: Option<GucUpdateLi>,
  pub(crate) backend_pid: i32,
  pub(crate) listening_channel_li: &'a [String],
  /// Strength of the `LANGUAGE sql` routine registration, if any.
  pub(crate) udf_eval: UdfHook<'a, B, P>,
  /// Cancellation token of the statement owning this host, if any.
  pub(crate) abort: Option<AbortToken>,
}

/// Inputs to construct a system-function host for synchronous SPI evaluation.
pub(crate) struct SpiSysHostReq<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> {
  pub(crate) engine: &'a Rc<EngineCtx<B, P>>,
  pub(crate) auth: &'a SessionIdentity,
  pub(crate) outer_superuser: bool,
  pub(crate) login_role_name: &'a str,
  pub(crate) catalog: &'a EmbedCatalog,
  pub(crate) guc: &'a HashMap<String, String>,
  /// Session sink of staged GUC writes owned by the active statement.
  pub(crate) guc_update_li: Option<GucUpdateLi>,
  pub(crate) now_sec: i64,
  pub(crate) backend_pid: i32,
}

/// Builds the system-view host used by SPI expressions that call system functions.
pub(crate) fn build_spi_sys_host<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: SpiSysHostReq<'_, B, P>,
) -> PgResult<SysEvalHost<PgSysViewProvider>> {
  let SpiSysHostReq {
    engine,
    auth,
    outer_superuser,
    login_role_name,
    catalog,
    guc,
    guc_update_li,
    now_sec,
    backend_pid,
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let db_id = DatabaseId::new(auth.db_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let cap_mask = if auth.is_superuser || auth.is_system {
    CapMask::from_raw(CAP_TENANT_ADMIN)
  } else {
    CapMask::from_raw(0)
  };
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    org_id,
    db_id,
    role_id,
    auth.db_name.as_ref(),
    auth.tenant_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_cap_mask(cap_mask)
  .with_superuser(auth.is_superuser)
  .with_login_user(login_role_name);
  let mut sys_ctx =
    SysContext::new(sys_auth, now_sec, backend_pid).with_outer_superuser(outer_superuser);
  for (key, value) in guc {
    if let Some(entry) = sys_ctx
      .setting_li
      .iter_mut()
      .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
    {
      entry.1 = value.clone();
    } else {
      sys_ctx.setting_li.push((key.clone(), value.clone()));
    }
  }
  let role_member_li: Vec<(String, String)> = catalog
    .role_member_li
    .iter()
    .map(|(grant, member)| (grant.to_string(), member.to_string()))
    .collect();
  let usage = build_usage_snapshot(engine.as_ref(), org_id, db_id);
  let sys_ctx = sys_ctx
    .with_role_member_li(role_member_li)
    .with_usage(usage);
  let sys_ctx = match guc_update_li {
    Some(sink) => sys_ctx.with_guc_sink(sink),
    None => sys_ctx,
  };
  let source = cached_snapshot_source(engine.as_ref(), auth, catalog)?;
  let provider = PgSysViewProvider::new(sys_ctx, source)
    .with_cluster(Rc::new(EngineClusterRuntime::<B, P>(Rc::clone(engine))));
  Ok(SysEvalHost::new(provider))
}

pub(crate) fn build_sys_host_for_part<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  req: PartSysHostReq<'_, B, P>,
) -> PgResult<Rc<PgHost<B, P>>> {
  let PartSysHostReq {
    engine,
    auth,
    outer_superuser,
    catalog,
    sequence,
    guc,
    guc_update_li,
    backend_pid,
    listening_channel_li,
    udf_eval,
    abort,
  } = req;
  let org_id = OrgId::new(auth.tenant_id.get());
  let role_id = RoleId::new(auth.principal_id.get());
  let cap_mask = if auth.is_superuser || auth.is_system {
    CapMask::from_raw(CAP_TENANT_ADMIN)
  } else {
    CapMask::from_raw(0)
  };
  let source = cached_snapshot_source(engine.as_ref(), auth, catalog)?;
  let sys_auth = AnyDbSysviewSessionIdentity::database_scoped(
    org_id,
    DatabaseId::new(auth.db_id.get()),
    role_id,
    auth.db_name.as_ref(),
    auth.tenant_name.as_ref(),
    auth.principal_name.as_ref(),
  )
  .with_cap_mask(cap_mask)
  .with_superuser(auth.is_superuser);
  let mut sys_ctx =
    SysContext::new(sys_auth, now_sec(), backend_pid).with_outer_superuser(outer_superuser);
  for (key, value) in guc {
    if let Some(entry) = sys_ctx
      .setting_li
      .iter_mut()
      .find(|(existing, _)| existing.eq_ignore_ascii_case(key))
    {
      entry.1 = value.clone();
    } else {
      sys_ctx.setting_li.push((key.clone(), value.clone()));
    }
  }
  let sys_ctx = sys_ctx
    .with_listening_channel_li(listening_channel_li.to_vec())
    .with_usage(UsageSnapshot::default())
    .with_sequence(Rc::clone(sequence));
  let sys_ctx = match &guc_update_li {
    Some(sink) => sys_ctx.with_guc_sink(Rc::clone(sink)),
    None => sys_ctx,
  };
  let plugin_reg = build_plugin_reg_for_query(
    engine,
    auth.tenant_id,
    DatabaseId::new(auth.db_id.get()),
    udf_eval,
    guc,
  );
  let mut provider = PgExecProvider::<B, P, UnavailableAdvisory, UnavailableRefill>::base(
    PgSysViewProvider::new(sys_ctx, source)
      .with_cluster(Rc::new(EngineClusterRuntime::<B, P>(Rc::clone(engine)))),
    UnavailableAdvisory,
    UnavailableRefill,
  )
  .with_acl_strict(engine.db_acl_strict(org_id, DatabaseId::new(auth.db_id.get())))
  .with_plugin_reg(Rc::clone(&plugin_reg))
  .with_node_plugin_cfg(engine.plugin.node_cfg)
  .with_compute_slots(Rc::clone(&engine.plugin.compute_slots))
  .with_mail(engine.mail.clone(), Rc::as_ptr(sequence) as usize as u64)
  .with_auth(engine.auth.clone(), Rc::as_ptr(sequence) as usize as u64)
  .with_s3(engine.s3.clone(), Rc::as_ptr(sequence) as usize as u64)
  .with_tls_cert(
    engine.tls_cert.clone(),
    Rc::as_ptr(sequence) as usize as u64,
  )
  .with_trigger(engine.trigger.clone(), Rc::as_ptr(sequence) as usize as u64)
  .with_dns(engine.dns.clone(), Rc::as_ptr(sequence) as usize as u64)
  .with_session_identity(SessionIdentity::clone(auth));
  #[cfg(feature = "cron")]
  {
    provider = provider.with_cron(engine.cron.clone(), cron_key_for(sequence));
  }
  provider.guc_update_li = guc_update_li.clone();
  if let Some(ref token) = abort {
    provider = provider.with_abort(PluginAbort::from_token(token.clone()));
  }
  let mut host = SysEvalHost::new(provider).with_plugin_reg(plugin_reg);
  if let Some(abort) = abort {
    host = host.with_abort(abort);
  }
  Ok(Rc::new(host))
}

type OptQueryHost<B, P> = Option<Rc<PgQueryHost<B, P>>>;

pub(super) fn build_sys_host_with_pl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  spi_cache: OptSpiCache<B, P>,
) -> PgResult<OptQueryHost<B, P>> {
  let org_id = OrgId::new(ctx.auth.tenant_id.get());
  let Some(catalog) = ctx.catalog.clone() else {
    return Ok(None);
  };
  let source = cached_snapshot_source(ctx.engine, ctx.auth, catalog.as_ref())?;
  let udf_eval = SqlUdfEval::<B, P>::new(SqlUdfReq {
    engine: Rc::clone(&ctx.engine_rc),
    auth: ctx.auth,
    outer_superuser: ctx.outer_superuser,
    bypass_rls: ctx.bypass_rls,
    catalog: Rc::clone(&catalog),
    sequence: &ctx.sequence,
    guc: ctx.guc,
    guc_update_li: Some(Rc::clone(&ctx.guc_update_li)),
    listening_channel_li: &ctx.listening_channel_li,
    backend_pid: ctx.backend_pid,
    now_micro: ctx.stmt_now_micro,
    abort: Some(ctx.abort.clone()),
  })?;
  let plugin_reg = build_plugin_reg_for_query(
    ctx.engine,
    ctx.auth.tenant_id,
    DatabaseId::new(ctx.auth.db_id.get()),
    UdfHook::Strong(&udf_eval),
    ctx.guc,
  );
  let sys_ctx = ctx.sys_context(now_sec());
  let advisory_call = ctx.advisory_call();
  let sequence_refill = ctx.sequence_refill();
  let provider = PgQueryProvider::<B, P>::new(
    PgSysViewProvider::new(sys_ctx, source).with_cluster(Rc::new(EngineClusterRuntime::<B, P>(
      Rc::clone(&ctx.engine_rc),
    ))),
    Some(Rc::clone(&ctx.guc_update_li)),
    spi_cache,
    advisory_call,
    sequence_refill,
  )
  .with_acl_strict(
    ctx
      .engine
      .db_acl_strict(org_id, DatabaseId::new(ctx.auth.db_id.get())),
  )
  .with_abort(PluginAbort::from_token(ctx.abort.clone()))
  .with_plugin_reg(Rc::clone(&plugin_reg))
  .with_node_plugin_cfg(ctx.engine.plugin.node_cfg)
  .with_compute_slots(Rc::clone(&ctx.engine.plugin.compute_slots))
  .with_mail(
    ctx.engine.mail.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_auth(
    ctx.engine.auth.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_s3(
    ctx.engine.s3.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_tls_cert(
    ctx.engine.tls_cert.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_trigger(
    ctx.engine.trigger.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_dns(
    ctx.engine.dns.clone(),
    Rc::as_ptr(&ctx.sequence) as usize as u64,
  )
  .with_session_identity(SessionIdentity::clone(ctx.auth));
  #[cfg(feature = "cron")]
  let provider = provider.with_cron(ctx.engine.cron.clone(), cron_key_for(&ctx.sequence));
  let host = SysEvalHost::new(provider)
    .with_plugin_reg(plugin_reg)
    .with_abort(ctx.abort.clone())
    .with_effect(Rc::clone(&ctx.effect));
  Ok(Some(Rc::new(host)))
}

pub(super) fn build_sys_host_if_needed_with_pl<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &BridgeCtx<'_, B, P>,
  plan: &PlanRef<'_>,
  spi_cache: OptSpiCache<B, P>,
) -> PgResult<OptQueryHost<B, P>> {
  if !plan_needs_sys_host(plan) {
    return Ok(None);
  }
  build_sys_host_with_pl(ctx, spi_cache)
}
