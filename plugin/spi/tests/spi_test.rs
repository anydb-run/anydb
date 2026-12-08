//! Integration tests for `anydb_plugin_spi` (`PluginSet`, `PgPlugin`, `PluginRegistry`).

use core::cell::Cell;
use std::{borrow::Cow, rc::Rc};

use anydb_base::{OwnedDatum, SQLSTATE_INTERNAL_ERROR, SqlType};
use anydb_plugin_spi::{
  InstallExtOpt, LocalPluginCallCtx, PgPlugin, PluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginRegistry, PluginSet, PluginSqlResult,
  PluginTypeDef, Result as PluginResult, normalize_ext_name, plugin_err,
};

fn as_int(datum: Option<&OwnedDatum>) -> i32 {
  match datum {
    Some(OwnedDatum::Int4(value)) => *value,
    Some(OwnedDatum::Int8(value)) => *value as i32,
    _ => 0,
  }
}

fn demo_double(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  Ok(OwnedDatum::Int4(as_int(arg_li.first()) * 2))
}

fn demo_series(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> PluginResult<Vec<Vec<OwnedDatum>>> {
  let n = as_int(arg_li.first());
  Ok((1..=n).map(|value| vec![OwnedDatum::Int4(value)]).collect())
}

/// `Send + Sync` marker plugin used through [`PluginSet`] (no stored handlers).
#[derive(Clone)]
struct MarkerPlugin {
  manifest: PluginManifest,
  auto: bool,
  fail_install: bool,
}

impl MarkerPlugin {
  fn new(name: &str) -> Self {
    Self {
      manifest: PluginManifest::simple(name, "1.0", name),
      auto: false,
      fail_install: false,
    }
  }

  fn with_require(mut self, require_li: &[&str]) -> Self {
    self.manifest.require_li = require_li.iter().map(|item| (*item).to_owned()).collect();
    self
  }
}

impl PgPlugin for MarkerPlugin {
  fn manifest(&self) -> PluginManifest {
    self.manifest.clone()
  }

  fn auto_install(&self) -> bool {
    self.auto
  }

  fn on_install(&self, _host: &mut dyn PluginHost) -> PluginResult<()> {
    if self.fail_install {
      return Err(plugin_err(SQLSTATE_INTERNAL_ERROR, "boom"));
    }
    Ok(())
  }
}

/// Configurable plugin holding handlers, registered directly for ownership tests.
#[derive(Clone)]
struct TestPlugin {
  manifest: PluginManifest,
  func_li: Vec<PluginFuncDef>,
  op_li: Vec<PluginOpDef>,
  type_li: Vec<PluginTypeDef>,
  guc_li: Vec<PluginGucDef>,
  am_li: Vec<PluginIndexAmDef>,
  fail_install: bool,
}

impl TestPlugin {
  fn new(name: &str) -> Self {
    Self {
      manifest: PluginManifest::simple(name, "1.0", name),
      func_li: Vec::new(),
      op_li: Vec::new(),
      type_li: Vec::new(),
      guc_li: Vec::new(),
      am_li: Vec::new(),
      fail_install: false,
    }
  }

  fn with_require(mut self, require_li: &[&str]) -> Self {
    self.manifest.require_li = require_li.iter().map(|item| (*item).to_owned()).collect();
    self
  }
}

impl PgPlugin for TestPlugin {
  fn manifest(&self) -> PluginManifest {
    self.manifest.clone()
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    Box::leak(self.func_li.clone().into_boxed_slice())
  }

  fn op_li(&self) -> &'static [PluginOpDef] {
    Box::leak(self.op_li.clone().into_boxed_slice())
  }

  fn type_li(&self) -> &'static [PluginTypeDef] {
    Box::leak(self.type_li.clone().into_boxed_slice())
  }

  fn guc_li(&self) -> &'static [PluginGucDef] {
    Box::leak(self.guc_li.clone().into_boxed_slice())
  }

  fn index_am_li(&self) -> &'static [PluginIndexAmDef] {
    Box::leak(self.am_li.clone().into_boxed_slice())
  }

  fn on_install(&self, _host: &mut dyn PluginHost) -> PluginResult<()> {
    if self.fail_install {
      return Err(plugin_err(SQLSTATE_INTERNAL_ERROR, "boom"));
    }
    Ok(())
  }
}

struct LocalStatePlugin {
  counter: Rc<Cell<i32>>,
}

impl PgPlugin for LocalStatePlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("local_counter", "0.1", "core-local counter plugin")
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    let counter = Rc::clone(&self.counter);
    Box::leak(
      vec![PluginFuncDef::scalar(
        "next_local_tick",
        Vec::new(),
        SqlType::Int4,
        Rc::new(move |_, _| {
          let next = counter.get() + 1;
          counter.set(next);
          Ok(OwnedDatum::Int4(next))
        }),
      )]
      .into_boxed_slice(),
    )
  }
}

#[derive(Default)]
struct DummySqlHost {
  installed_flag: String,
}

impl PluginHost for DummySqlHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_row: u64,
  ) -> PluginResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    (name == "demo_ext.installed").then_some(Cow::Borrowed(self.installed_flag.as_str()))
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    if name == "demo_ext.installed" {
      self.installed_flag = value.to_owned();
    }
    Ok(())
  }
}

fn demo_plugin() -> TestPlugin {
  let mut plugin = TestPlugin::new("demo_ext");
  plugin.func_li = vec![
    PluginFuncDef::scalar_fn(
      "demo_double",
      vec![SqlType::Int4],
      SqlType::Int4,
      demo_double,
    ),
    PluginFuncDef::set_fn(
      "demo_series",
      vec![SqlType::Int4],
      SqlType::Int4,
      demo_series,
    ),
  ];
  plugin.op_li = vec![PluginOpDef {
    symbol: String::from("%%"),
    left_ty: Some(SqlType::Int4),
    right_ty: SqlType::Int4,
    ret_ty: SqlType::Int4,
    func_name: String::from("demo_double"),
  }];
  plugin.type_li = vec![PluginTypeDef {
    name: String::from("demo_int"),
    base_ty: SqlType::Int4,
    case_insensitive: false,
    input_func: None,
    output_func: None,
  }];
  plugin.guc_li = vec![PluginGucDef {
    name: String::from("demo_ext.limit"),
    default_val: String::from("1"),
    short_desc: String::from("demo limit"),
  }];
  plugin
}

fn install(registry: &mut PluginRegistry, plugin: TestPlugin) -> PluginResult<()> {
  let name = plugin.manifest.name.clone();
  registry.register_builtin(Rc::new(plugin));
  registry.install_builtin(&name, None, None, false, false)?;
  Ok(())
}

#[test]
fn normalize_extension_alias() {
  assert_eq!(normalize_ext_name("UUID_OSSP"), "uuid-ossp");
  assert_eq!(normalize_ext_name("pgvector"), "vector");
  assert_eq!(normalize_ext_name("pg_trgm"), "pg_trgm");
}

#[test]
fn plugin_set_populates_and_auto_install() -> PluginResult<()> {
  let set = PluginSet::new()
    .with_plugin(MarkerPlugin::new("demo_ext"))
    .with_auto_plugin_factory(|| LocalStatePlugin {
      counter: Rc::new(Cell::new(0)),
    })
    .with_native_dir("custom_pg_ext");

  assert_eq!(set.len(), 2);
  assert!(set.native_abi_enabled());
  assert_eq!(set.native_dir_li().len(), 1);

  let mut reg = PluginRegistry::new();
  set.populate(&mut reg)?;
  assert!(reg.has_builtin("demo_ext"));
  assert!(!reg.is_installed("demo_ext"));
  assert!(reg.is_installed("local_counter"));

  let tick = reg
    .resolve_func("next_local_tick", 0)
    .cloned()
    .expect("auto-installed function");
  let mut ctx = LocalPluginCallCtx::new(Some(reg.guc_map_mut()));
  assert_eq!(tick.eval_scalar(&[], &mut ctx)?, OwnedDatum::Int4(1));
  assert_eq!(tick.eval_scalar(&[], &mut ctx)?, OwnedDatum::Int4(2));
  Ok(())
}

#[test]
fn populate_handles_out_of_order_prereq() -> PluginResult<()> {
  let set = PluginSet::new()
    .with_auto_plugin(MarkerPlugin::new("dep_ext").with_require(&["base_ext"]))
    .with_plugin(MarkerPlugin::new("base_ext"));

  let mut reg = PluginRegistry::new();
  set.populate(&mut reg)?;
  assert!(reg.is_installed("base_ext"));
  assert!(reg.is_installed("dep_ext"));
  Ok(())
}

#[test]
fn populate_detects_dependency_cycle() {
  let set = PluginSet::new()
    .with_auto_plugin(MarkerPlugin::new("cycle_a").with_require(&["cycle_b"]))
    .with_plugin(MarkerPlugin::new("cycle_b").with_require(&["cycle_a"]));
  let mut reg = PluginRegistry::new();
  let err = set.populate(&mut reg).expect_err("cycle must be rejected");
  assert!(
    err.message.contains("cycle"),
    "unexpected error: {}",
    err.message.as_str()
  );
}

#[test]
fn install_and_drop_lifecycle_is_ownership_aware() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  install(&mut reg, demo_plugin())?;

  // Default GUC from the manifest is readable and a definition is exposed.
  assert_eq!(reg.get_guc("DEMO_EXT.LIMIT"), Some("1"));
  assert!(reg.guc_def("demo_ext.limit").is_some());
  assert!(
    reg
      .resolve_op("%%", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
  assert!(reg.resolve_type("DEMO_INT").is_some());

  reg.rename_extension_schema("demo_ext", "analytics")?;
  assert_eq!(
    reg.installed("demo_ext").expect("installed").schema,
    "analytics"
  );

  let mut sql_host = DummySqlHost::default();
  assert!(reg.drop_extension_with_host("demo_ext", false, Some(&mut sql_host))?);
  assert!(reg.resolve_func("demo_double", 1).is_none());
  assert!(reg.resolve_type("demo_int").is_none());
  assert!(
    reg
      .resolve_op("%%", Some(SqlType::Int4), SqlType::Int4)
      .is_none()
  );
  assert!(reg.get_guc("demo_ext.limit").is_none());
  assert!(reg.guc_def("demo_ext.limit").is_none());
  Ok(())
}

#[test]
fn install_rolls_back_when_hook_fails() -> PluginResult<()> {
  let mut plugin = demo_plugin();
  plugin.fail_install = true;
  let mut reg = PluginRegistry::new();
  reg.register_builtin(Rc::new(plugin));
  let mut host = DummySqlHost::default();
  let err = reg
    .install_builtin_with_host("demo_ext", InstallExtOpt::default(), Some(&mut host))
    .expect_err("hook failure must surface");
  assert_eq!(err.message.as_str(), "boom");
  assert!(!reg.is_installed("demo_ext"));
  assert!(reg.resolve_func("demo_double", 1).is_none());
  assert!(reg.resolve_type("demo_int").is_none());
  assert!(
    reg
      .resolve_op("%%", Some(SqlType::Int4), SqlType::Int4)
      .is_none()
  );
  assert!(reg.get_guc("demo_ext.limit").is_none());
  Ok(())
}

#[test]
fn resolve_func_rejects_wrong_arity() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  install(&mut reg, demo_plugin())?;
  assert!(reg.resolve_func("demo_double", 1).is_some());
  assert!(reg.resolve_func("demo_double", 2).is_none());
  assert!(reg.resolve_func("missing", 1).is_none());
  Ok(())
}

#[test]
fn resolve_func_typed_prefers_exact_type() -> PluginResult<()> {
  let mut plugin = TestPlugin::new("typed_ext");
  plugin.func_li = vec![
    PluginFuncDef::scalar_fn(
      "typed_probe",
      vec![SqlType::Text],
      SqlType::Text,
      demo_double,
    ),
    PluginFuncDef::scalar_fn(
      "typed_probe",
      vec![SqlType::Bytea],
      SqlType::Text,
      demo_double,
    ),
  ];
  let mut reg = PluginRegistry::new();
  install(&mut reg, plugin)?;
  let text = reg
    .resolve_func_typed("typed_probe", &[SqlType::Text])
    .expect("text overload");
  assert_eq!(text.arg_ty_li, vec![SqlType::Text]);
  let bytea = reg
    .resolve_func_typed("typed_probe", &[SqlType::Bytea])
    .expect("bytea overload");
  assert_eq!(bytea.arg_ty_li, vec![SqlType::Bytea]);
  assert!(
    reg
      .resolve_func_typed("typed_probe", &[SqlType::Int4])
      .is_none()
  );
  Ok(())
}

#[test]
fn resolve_op_supports_left_anyelement() -> PluginResult<()> {
  let mut plugin = TestPlugin::new("op_ext");
  plugin.op_li = vec![PluginOpDef {
    symbol: String::from("@@"),
    left_ty: Some(SqlType::AnyElement),
    right_ty: SqlType::Text,
    ret_ty: SqlType::Bool,
    func_name: String::from("demo_double"),
  }];
  let mut reg = PluginRegistry::new();
  install(&mut reg, plugin)?;
  assert!(
    reg
      .resolve_op("@@", Some(SqlType::Int4), SqlType::Text)
      .is_some()
  );
  Ok(())
}

#[test]
fn shared_index_am_keeps_foreign_opclass() -> PluginResult<()> {
  let mut one = TestPlugin::new("am_one");
  one.am_li = vec![PluginIndexAmDef {
    name: String::from("gin"),
    opclass_li: vec![String::from("one_ops")],
  }];
  let mut two = TestPlugin::new("am_two");
  two.am_li = vec![PluginIndexAmDef {
    name: String::from("gin"),
    opclass_li: vec![String::from("two_ops")],
  }];
  let mut reg = PluginRegistry::new();
  install(&mut reg, one)?;
  install(&mut reg, two)?;
  let opclass_li = &reg.index_am("gin").expect("gin registered").opclass_li;
  assert_eq!(opclass_li.len(), 2);
  reg.drop_extension("am_one", false)?;
  let opclass_li = &reg
    .index_am("gin")
    .expect("gin still registered")
    .opclass_li;
  assert_eq!(opclass_li, &[String::from("two_ops")]);
  reg.drop_extension("am_two", false)?;
  assert!(reg.index_am("gin").is_none());
  Ok(())
}

#[test]
fn drop_rejects_dependents_without_cascade() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  let base = TestPlugin::new("base_ext");
  let dependent = TestPlugin::new("dep_ext").with_require(&["base_ext"]);
  install(&mut reg, base)?;
  install(&mut reg, dependent)?;
  let err = reg
    .drop_extension("base_ext", false)
    .expect_err("dependent extension must block drop");
  assert_eq!(err.sqlstate, "2BP01");
  reg.drop_extension_cascade("base_ext", false, None, true)?;
  assert!(!reg.is_installed("base_ext"));
  assert!(!reg.is_installed("dep_ext"));
  Ok(())
}

#[test]
fn oid_overflow_is_an_error_not_a_saturation() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(Rc::new(TestPlugin::new("oid_ext")));
  reg.set_next_oid(u32::MAX);
  let err = reg
    .install_builtin("oid_ext", None, None, false, false)
    .expect_err("OID overflow must error");
  assert_eq!(err.sqlstate, "54000");
  assert!(!reg.is_installed("oid_ext"));
  Ok(())
}

#[test]
fn eval_rejects_srf_in_scalar_context_and_bad_arity() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  install(&mut reg, demo_plugin())?;
  let srf = reg.resolve_func("demo_series", 1).expect("srf").clone();
  let mut ctx = LocalPluginCallCtx::new(None);
  assert!(srf.eval_scalar(&[OwnedDatum::Int4(3)], &mut ctx).is_err());
  assert_eq!(srf.eval_set(&[OwnedDatum::Int4(3)], &mut ctx)?.len(), 3);
  let scalar = reg.resolve_func("demo_double", 1).expect("scalar").clone();
  assert!(scalar.eval_scalar(&[], &mut ctx).is_err());
  Ok(())
}

#[test]
fn install_with_host_executes_lifecycle_hook() -> PluginResult<()> {
  let mut reg = PluginRegistry::new();
  reg.register_builtin(Rc::new(MarkerPlugin::new("hook_ext")));
  let mut host = DummySqlHost::default();
  reg.install_builtin_with_host(
    "hook_ext",
    InstallExtOpt {
      schema: Some("public"),
      version: None,
      if_not_exists: false,
      cascade: false,
    },
    Some(&mut host),
  )?;
  assert!(reg.is_installed("hook_ext"));
  Ok(())
}
