//! Unit and integration tests for `anydb_plugin_core` registry, scopes, array, jsonb, and crypto.

use std::rc::Rc;

use anydb_plugin_core::{
  ExtName, FuncSig, InstallExtOpt, InstalledExtension, LocalPluginCallCtx, Md5, NameFold,
  PluginFuncDef, PluginRegistry, PluginSet, SQLSTATE_DATATYPE_MISMATCH,
  SQLSTATE_FEATURE_NOT_SUPPORTED, Sha1, SqlArray, SqlArrayRef, err_sqlstate, hmac_sha1,
  jsonb_build_object, jsonb_from_json_str, md5, sha1, try_jsonb_to_string,
};
use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginResult, PluginScope, PluginSetBuf,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use ihash::{HashMap, HashMapExt};

const BASE_FUNC_LI: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
  "base_add",
  &[SqlType::Int4, SqlType::Int4],
  SqlType::Int4,
)];

#[derive(Clone)]
struct BasePlugin {
  manifest: PluginManifest,
}

impl Default for BasePlugin {
  fn default() -> Self {
    Self {
      manifest: PluginManifest::static_simple("base_ext", "1.0", "base"),
    }
  }
}

#[derive(Clone)]
struct DepPlugin {
  manifest: PluginManifest,
}

impl DepPlugin {
  fn new() -> Self {
    let mut manifest = PluginManifest::simple("dep_ext", "1.0", "dependent");
    manifest.require_li = vec!["base_ext".into()].into();
    Self { manifest }
  }
}

fn fn_add(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  match arg_li {
    [Datum::Int4(a), Datum::Int4(b)] => Ok(OwnedDatum::Int4(a + b)),
    _ => Ok(OwnedDatum::Null),
  }
}

impl PgPlugin for BasePlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    BASE_FUNC_LI
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name.eq_ignore_ascii_case("base_add") {
      return fn_add(arg_li);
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

impl PgPlugin for DepPlugin {
  fn manifest(&self) -> &PluginManifest {
    &self.manifest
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
fn name_fold_and_ext_name_normalize_aliases() {
  assert_eq!(NameFold::canonical("  UUID_OSSP ").as_str(), "uuid-ossp");
  assert_eq!(NameFold::canonical("pgvector").as_str(), "vector");
  let key = ExtName::new("pgvector");
  assert!(key.is_inline());
  assert_eq!(key.as_str(), "vector");
}

#[test]
fn scope_isolation_and_delta_rollback() {
  let scope_a = PluginScope::new(TenantId::new(1).expect("nz"), DatabaseId::new(10));
  let scope_b = PluginScope::new(TenantId::new(1).expect("nz"), DatabaseId::new(20));

  let mut reg = PluginRegistry::new();
  let set = PluginSet::new()
    .with_plugin(BasePlugin::default())
    .with_plugin(DepPlugin::new());
  set.populate(&mut reg).expect("populate");

  let mut delta = reg.begin_delta(scope_a);
  assert!(
    reg
      .install_builtin_recorded(
        "dep_ext",
        InstallExtOpt {
          cascade: true,
          ..InstallExtOpt::default()
        },
        None,
        &mut delta,
      )
      .expect("cascade install")
  );
  assert!(reg.is_installed_in(scope_a, "base_ext"));
  assert!(reg.is_installed_in(scope_a, "dep_ext"));
  assert!(!reg.is_installed_in(scope_b, "base_ext"));

  reg.rollback_delta(&mut delta);
  assert!(!reg.is_installed_in(scope_a, "base_ext"));
  assert!(!reg.is_installed_in(scope_a, "dep_ext"));
  assert_eq!(reg.scope_cnt(), 0);
}

#[test]
fn local_call_ctx_and_func_invoke() {
  let mut guc_map: HashMap<ExtName, String> = HashMap::new();
  let mut ctx = LocalPluginCallCtx::new(&mut guc_map);
  let sql_err = ctx
    .exec_sql("SELECT 1", true, 1)
    .expect_err("local call ctx must reject SPI SQL");
  assert_eq!(err_sqlstate(&sql_err), SQLSTATE_FEATURE_NOT_SUPPORTED);

  let def = PluginFuncDef::static_scalar(
    "base_add",
    &[SqlType::Int4, SqlType::Int4],
    SqlType::Int4,
    fn_add,
  );
  let out = def
    .invoke_scalar(&[Datum::Int4(2), Datum::Int4(3)], &mut ctx)
    .expect("invoke");
  assert_eq!(out, OwnedDatum::Int4(5));
  let null_out = def
    .invoke_scalar(&[Datum::Null, Datum::Int4(3)], &mut ctx)
    .expect("strict null");
  assert_eq!(null_out, OwnedDatum::Null);

  let mut reg = PluginRegistry::new();
  reg.register_builtin(BasePlugin::default());
  assert_eq!(
    PluginCatalogView::manifest(&reg, "base_ext").map(|m| m.default_version.as_ref()),
    Some("1.0")
  );
  reg
    .install_builtin("base_ext", None, None, false, false)
    .expect("install base_ext");
  assert_eq!(
    PluginCatalogView::resolve_func(&reg, "base_add", 2).map(|def| def.ret_ty),
    Some(SqlType::Int4)
  );
  assert_eq!(
    PluginCatalogView::resolve_func_typed(&reg, "base_add", &[SqlType::Int4, SqlType::Int4])
      .map(|def| def.volatility),
    Some(PluginVolatility::Immutable)
  );
}

#[test]
fn array_jsonb_and_crypto_roundtrip() {
  let empty = SqlArray::try_empty(SqlType::Text).expect("empty text array");
  let empty_view = SqlArrayRef::from_ref(empty.as_view()).expect("empty array view");
  assert_eq!(empty_view.ndim(), 0);
  assert_eq!(empty_view.dim_len(0), None);
  assert_eq!(empty_view.lbound(0), None);
  assert!(empty_view.dim_li().is_empty());
  assert!(empty_view.lbound_li().is_empty());

  for bad_ty in [SqlType::Void, SqlType::Record, SqlType::AnyArray] {
    let err = SqlArray::try_empty(bad_ty).expect_err("pseudo-type empty array must fail");
    assert_eq!(err_sqlstate(&err), SQLSTATE_DATATYPE_MISMATCH);
    let parse_err =
      SqlArray::parse_pg_text(bad_ty, b"{}").expect_err("pseudo-type empty text array must fail");
    assert_eq!(err_sqlstate(&parse_err), SQLSTATE_DATATYPE_MISMATCH);
  }

  let arr = SqlArray::from_text_slice(&["alpha", "beta"]).expect("text array");
  let view = SqlArrayRef::from_ref(arr.as_view()).expect("array view");
  assert_eq!(view.elem_type(), SqlType::Text);
  assert_eq!(view.ndim(), 1);
  assert_eq!(view.dim_len(0), Some(2));
  assert_eq!(view.lbound(0), Some(1));
  assert_eq!(view.dim_li(), vec![2]);
  assert_eq!(view.lbound_li(), vec![1]);
  assert_eq!(view.len(), 2);
  assert_eq!(view.get_str(0), Some("alpha"));
  assert_eq!(view.get_str(1), Some("beta"));

  let doc = jsonb_build_object(&[("b", Datum::Text("2")), ("a", Datum::Null)]).expect("jsonb");
  assert_eq!(
    try_jsonb_to_string(doc.as_view()).unwrap(),
    "{\"a\":null,\"b\":\"2\"}"
  );

  let loose = jsonb_from_json_str("{\"x\": 42, \"ok\": true}").expect("loose");
  assert_eq!(
    try_jsonb_to_string(loose.as_view()).unwrap(),
    "{\"x\":42,\"ok\":true}"
  );

  assert_eq!(md5(b"abc").len(), 16);
  assert_eq!(sha1(b"abc").len(), 20);
  assert_eq!(hmac_sha1(b"key", b"data").len(), 20);
  let mut h_md5 = Md5::new();
  h_md5.update(b"abc");
  assert_eq!(h_md5.finalize(), md5(b"abc"));
  let mut h_sha1 = Sha1::new();
  h_sha1.update(b"abc");
  assert_eq!(h_sha1.finalize(), sha1(b"abc"));
}

fn stub_installed_ext(name: &str, require_li: &[&str]) -> InstalledExtension {
  InstalledExtension {
    oid: 0,
    name: name.to_owned(),
    schema: String::from("public"),
    version: String::from("1.0"),
    relocatable: true,
    comment: String::new(),
    from_native_abi: true,
    func_name_li: Rc::from(Vec::<String>::new()),
    func_sig_li: Rc::from(Vec::<FuncSig>::new()),
    type_name_li: Rc::from(Vec::<String>::new()),
    op_def_li: Rc::from(Vec::<Rc<PluginOpDef>>::new()),
    guc_name_li: Rc::from(Vec::<String>::new()),
    index_am_li: Rc::from(Vec::<PluginIndexAmDef>::new()),
    require_li: Rc::from(
      require_li
        .iter()
        .map(|req| (*req).to_owned())
        .collect::<Vec<_>>(),
    ),
  }
}

#[test]
fn drop_cascade_terminates_on_recorded_dependency_cycle_and_diamond() {
  let scope = PluginScope::new(TenantId::new(1).expect("nz"), DatabaseId::new(42));
  let mut reg = PluginRegistry::new();

  reg
    .record_installed_in(scope, stub_installed_ext("ext_a", &["EXT_B"]))
    .expect("record ext_a");
  reg
    .record_installed_in(scope, stub_installed_ext("ext_b", &["ext_a"]))
    .expect("record ext_b");

  assert!(
    reg
      .drop_extension_cascade_in(scope, "ext_a", false, None, false)
      .is_err(),
    "non-cascade drop must still reject dependent extension"
  );
  assert!(
    reg
      .drop_extension_cascade_in(scope, "ext_a", false, None, true)
      .expect("cascade drop on A <-> B cycle must converge without stack overflow")
  );
  assert!(!reg.is_installed_in(scope, "ext_a"));
  assert!(!reg.is_installed_in(scope, "ext_b"));

  reg
    .record_installed_in(scope, stub_installed_ext("root", &[]))
    .expect("root");
  reg
    .record_installed_in(scope, stub_installed_ext("mid_1", &["root"]))
    .expect("mid_1");
  reg
    .record_installed_in(scope, stub_installed_ext("mid_2", &["root"]))
    .expect("mid_2");
  reg
    .record_installed_in(scope, stub_installed_ext("leaf", &["mid_1", "mid_2"]))
    .expect("leaf");

  assert!(
    reg
      .drop_extension_cascade_in(scope, "root", false, None, true)
      .expect("diamond cascade drop")
  );
  assert_eq!(reg.scope_cnt(), 0);
}
