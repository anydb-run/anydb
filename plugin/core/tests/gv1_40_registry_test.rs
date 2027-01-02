//! Targeted tests for `GV1_40`: bounded `db_map` LRU eviction, zero-clone install,
//! and copy-on-write `scoped_view`.

use std::{borrow::Cow, rc::Rc};

use anydb_plugin_core::{
  InstallExtOpt, LocalPluginCallCtx, PluginRegistry, SQLSTATE_DUPLICATE_OBJECT, err_sqlstate,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginOpDef,
  PluginResult, PluginScope, PluginSetBuf,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

const SAMPLE_FUNC_LI: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
  "gv1_40_echo",
  &[SqlType::Int4],
  SqlType::Int4,
)];

// Static binary operator descriptor backing the sample extension.
const SAMPLE_OP_LI: &[PluginOpDef] = &[PluginOpDef::static_binary(
  "@@@",
  Some(SqlType::Int4),
  SqlType::Int4,
  SqlType::Int4,
  "gv1_40_echo",
)];

#[derive(Clone, Default)]
struct SamplePlugin;

impl PgPlugin for SamplePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest = PluginManifest::static_simple("gv1_40_ext", "1.0", "sample");
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    SAMPLE_FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    SAMPLE_OP_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("gv1_40_echo")
      && let [Datum::Int4(v)] = arg_li
    {
      return Ok(OwnedDatum::Int4(*v));
    }
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

#[derive(Clone, Default)]
struct PrePlugin;

impl PgPlugin for PrePlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("gv1_40_pre", "1.0", "preinstalled");
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    const PRE_LI: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "gv1_40_pre_fn",
      &[],
      SqlType::Int4,
    )];
    PRE_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("gv1_40_pre_fn") {
      return Ok(OwnedDatum::Int4(42));
    }
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

struct StressPlugin {
  manifest: PluginManifest,
  func_li: Vec<SpiPluginFuncDef>,
  op_li: Vec<PluginOpDef>,
}

fn stress_plugin(func_cnt: usize, op_cnt: usize) -> StressPlugin {
  let func_li = (0..func_cnt)
    .map(|idx| {
      let mut def = SpiPluginFuncDef::static_scalar("stress_fn", &[SqlType::Int4], SqlType::Int4);
      def.name = Cow::Owned(format!("stress_fn_{idx}"));
      def
    })
    .collect();
  let op_li = (0..op_cnt)
    .map(|idx| {
      let mut op = PluginOpDef::static_binary(
        "@@@",
        Some(SqlType::Int4),
        SqlType::Int4,
        SqlType::Int4,
        "stress_fn_0",
      );
      op.symbol = Cow::Owned(format!("@@{idx}@@"));
      op
    })
    .collect();
  StressPlugin {
    manifest: PluginManifest::simple("gv1_40_stress", "1.0", "stress"),
    func_li,
    op_li,
  }
}

impl PgPlugin for StressPlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    &self.func_li
  }

  fn op_li(&self) -> &[PluginOpDef] {
    &self.op_li
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

#[test]
fn gv1_40_non_empty_scopes_bound_db_map_with_lru_eviction() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(SamplePlugin);

  for idx in 1_u64..=600 {
    let tid = TenantId::new(idx).expect("tenant");
    let scope = PluginScope::with_gen(tid, DatabaseId::new(1), idx);
    let installed = reg
      .install_builtin_in(scope, "gv1_40_ext", InstallExtOpt::default(), None)
      .expect("install in scope");
    assert!(installed);
    assert!(reg.scope_cnt() <= PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
  }

  assert_eq!(reg.scope_cnt(), PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
  assert_eq!(reg.scope_evict_cnt(), 600 - 512);

  // Earliest non-empty tenant scope was evicted; latest remains present.
  let evicted_scope = PluginScope::with_gen(TenantId::new(1).expect("t1"), DatabaseId::new(1), 1);
  let latest_scope =
    PluginScope::with_gen(TenantId::new(600).expect("t600"), DatabaseId::new(1), 600);
  assert!(!reg.has_scope(evicted_scope));
  assert!(reg.has_scope(latest_scope));
  assert!(
    reg
      .resolve_op_in(latest_scope, "@@@", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );

  // Re-installing in a duplicate scope still raises SQLSTATE 42710.
  let dup_err = reg
    .install_builtin_in(latest_scope, "gv1_40_ext", InstallExtOpt::default(), None)
    .expect_err("duplicate extension");
  assert_eq!(err_sqlstate(&dup_err), SQLSTATE_DUPLICATE_OBJECT);

  // Shrinking max_scope_cnt immediately trims excess entries.
  reg.set_max_scope_cnt(16);
  assert_eq!(reg.scope_cnt(), 16);
  let mut host = LocalPluginCallCtx::default();
  let res = reg
    .resolve_func_in(latest_scope, "gv1_40_echo", 1)
    .expect("fn")
    .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(7)]), &mut host)
    .expect("eval");
  assert_eq!(res, OwnedDatum::Int4(7));
}

#[test]
fn gv1_40_scoped_view_shares_preinstalled_and_isolates_mutations() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(PrePlugin);
  reg.register_builtin(SamplePlugin);
  assert!(reg.install_preinstalled("gv1_40_pre").expect("preinstall"));

  let scope_a = PluginScope::new(TenantId::new(11).expect("t11"), DatabaseId::new(2));
  reg
    .install_builtin_in(scope_a, "gv1_40_ext", InstallExtOpt::default(), None)
    .expect("install scope_a");
  reg.set_guc_in(scope_a, "gv1_40.mode", "base");

  let mut view_1 = reg.scoped_view(scope_a);
  let view_2 = reg.scoped_view(scope_a);
  assert!(view_1.is_installed("gv1_40_pre"));
  assert!(view_1.is_installed("gv1_40_ext"));
  assert_eq!(view_1.get_guc("gv1_40.mode"), Some("base"));

  // Copy-on-write mutation on view_1 must not leak to view_2 or parent registry.
  view_1.set_guc("gv1_40.mode", "override");
  assert_eq!(view_1.get_guc("gv1_40.mode"), Some("override"));
  assert_eq!(view_2.get_guc("gv1_40.mode"), Some("base"));
  assert_eq!(reg.get_guc_in(scope_a, "gv1_40.mode"), Some("base"));

  let removed = reg.remove_scope(scope_a).expect("removed state");
  assert!(removed.contains("gv1_40_ext"));
  assert!(!reg.has_scope(scope_a));
}

#[test]
fn gv1_40_thousand_tenants_share_sixteen_hundred_function_descriptors() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(stress_plugin(1_600, 1_400));
  let (shared_op, shared_op_li, shared_sig, shared_state) = {
    let entry = reg
      .builtin_catalog()
      .get("gv1_40_stress")
      .expect("stress extension catalog entry");
    (
      Rc::clone(&entry.op_li[0]),
      Rc::clone(&entry.contribution.op_def_li),
      Rc::clone(&entry.contribution.func_sig_li),
      Rc::clone(&entry.shared_state),
    )
  };

  let mut latest_scope = PluginScope::default();
  for idx in 1_u64..=1_000 {
    let tid = TenantId::new(idx).expect("tenant");
    let scope = PluginScope::with_gen(tid, DatabaseId::new(1), idx);
    assert!(
      reg
        .install_builtin_in(scope, "gv1_40_stress", InstallExtOpt::default(), None)
        .expect("install stress extension")
    );
    assert!(reg.scope_cnt() <= PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
    latest_scope = scope;
  }

  // Descriptor tables and shared built-in state are shared by pointer across scopes.
  assert!(Rc::strong_count(&shared_sig) >= PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
  assert!(Rc::strong_count(&shared_op_li) >= PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
  assert!(Rc::strong_count(&shared_state) >= PluginRegistry::DEFAULT_MAX_SCOPE_CNT);
  assert_eq!(shared_sig.len(), 1_600);

  let installed = reg
    .installed_in(latest_scope, "gv1_40_stress")
    .expect("installed");
  assert!(Rc::ptr_eq(&installed.func_sig_li, &shared_sig));
  assert!(Rc::ptr_eq(&installed.op_def_li[0], &shared_op));
  assert!(
    reg
      .resolve_func_in(latest_scope, "stress_fn_1599", 1)
      .is_some()
  );
  assert!(
    reg
      .resolve_op_in(latest_scope, "@@1399@@", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
}

#[test]
fn gv5_47_capacity_eviction_protects_active_scope() {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(SamplePlugin);
  reg.set_max_scope_cnt(3);

  let active = PluginScope::with_gen(TenantId::new(1).expect("t1"), DatabaseId::new(1), 1);
  reg.set_scope(active);
  assert!(
    reg
      .install_builtin_in(active, "gv1_40_ext", InstallExtOpt::default(), None)
      .expect("install active")
  );

  for idx in 2_u64..=8 {
    let scope = PluginScope::with_gen(TenantId::new(idx).expect("tenant"), DatabaseId::new(1), idx);
    assert!(
      reg
        .install_builtin_in(scope, "gv1_40_ext", InstallExtOpt::default(), None)
        .expect("install other")
    );
    assert!(
      reg.has_scope(active),
      "active scope must never be evicted under capacity pressure at step {idx}"
    );
    assert!(
      reg.is_installed("gv1_40_ext"),
      "active scope extension must remain installed at step {idx}"
    );
  }
  assert!(reg.scope_cnt() <= 3);
}
