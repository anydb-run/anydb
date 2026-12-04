//! Integration tests for `anydb_plugin_spi` (`PluginSet`, `PgPlugin`, `PluginRegistry`).

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{OwnedDatum, SqlType};
use anydb_plugin_spi::{
  InstallExtOpt, LocalPluginCallCtx, PgPlugin, PluginFuncDef, PluginManifest, PluginOpDef,
  PluginRegistry, PluginSet, PluginSqlHost, PluginSqlResult, PluginTypeDef, Result as PluginResult,
  normalize_ext_name,
};

#[derive(Clone)]
struct DemoPlugin;

impl PgPlugin for DemoPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("demo_ext", "1.0", "demo plugin")
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar(
        "demo_double",
        vec![SqlType::Int4],
        SqlType::Int4,
        Rc::new(|args, _| {
          let v = match args.first() {
            Some(OwnedDatum::Int4(n)) => *n,
            Some(OwnedDatum::Int8(n)) => *n as i32,
            _ => 0,
          };
          Ok(OwnedDatum::Int4(v * 2))
        }),
      ),
      PluginFuncDef::set_returning(
        "demo_series",
        vec![SqlType::Int4],
        SqlType::Int4,
        Rc::new(|args, _| {
          let n = match args.first() {
            Some(OwnedDatum::Int4(v)) => *v,
            Some(OwnedDatum::Int8(v)) => *v as i32,
            _ => 0,
          };
          Ok((1..=n).map(|i| vec![OwnedDatum::Int4(i)]).collect())
        }),
      ),
    ]
  }

  fn op_li(&self) -> Vec<PluginOpDef> {
    vec![PluginOpDef {
      symbol: String::from("%%"),
      left_ty: Some(SqlType::Int4),
      right_ty: SqlType::Int4,
      ret_ty: SqlType::Int4,
      func_name: String::from("demo_double"),
    }]
  }

  fn type_li(&self) -> Vec<PluginTypeDef> {
    vec![PluginTypeDef {
      name: String::from("demo_int"),
      base_ty: SqlType::Int4,
      case_insensitive: false,
      input_func: None,
      output_func: None,
    }]
  }

  fn on_install(&self, host: &mut dyn PluginSqlHost) -> PluginResult<()> {
    host.set_guc("demo_ext.installed", "true")
  }

  fn on_drop(&self, host: &mut dyn PluginSqlHost) -> PluginResult<()> {
    host.set_guc("demo_ext.installed", "false")
  }
}

struct LocalStatePlugin {
  counter: Rc<Cell<i32>>,
}

impl PgPlugin for LocalStatePlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("local_counter", "0.1", "core-local counter plugin")
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    let counter = Rc::clone(&self.counter);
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
  }
}

#[derive(Default)]
struct DummySqlHost {
  installed_flag: String,
}

impl PluginSqlHost for DummySqlHost {
  fn exec_sql(
    &mut self,
    _sql: &str,
    _read_only: bool,
    _max_rows: u64,
  ) -> PluginResult<PluginSqlResult> {
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<String> {
    (name == "demo_ext.installed").then(|| self.installed_flag.clone())
  }

  fn set_guc(&mut self, name: &str, value: &str) -> PluginResult<()> {
    if name == "demo_ext.installed" {
      self.installed_flag = value.to_owned();
    }
    Ok(())
  }
}

#[test]
fn normalize_extension_aliases() {
  assert_eq!(normalize_ext_name("UUID_OSSP"), "uuid-ossp");
  assert_eq!(normalize_ext_name("pgvector"), "vector");
  assert_eq!(normalize_ext_name("pg_trgm"), "pg_trgm");
}

#[test]
fn plugin_set_populates_and_auto_installs() -> PluginResult<()> {
  let set = PluginSet::new()
    .with_plugin(DemoPlugin)
    .with_auto_plugin_factory(|| LocalStatePlugin {
      counter: Rc::new(Cell::new(0)),
    })
    .with_native_dir("/tmp/custom_pg_ext");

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
  {
    let mut ctx = LocalPluginCallCtx::new(Some(reg.guc_map_mut()));
    assert_eq!(tick.eval_scalar(&[], &mut ctx)?, OwnedDatum::Int4(1));
    assert_eq!(tick.eval_scalar(&[], &mut ctx)?, OwnedDatum::Int4(2));
  }

  let mut sql_host = DummySqlHost::default();
  assert!(reg.install_builtin_with_host(
    "demo_ext",
    InstallExtOpt {
      schema: Some("public"),
      version: None,
      if_not_exists: false,
      cascade: false,
    },
    Some(&mut sql_host),
  )?);
  assert_eq!(sql_host.installed_flag, "true");

  reg.rename_extension_schema("demo_ext", "analytics")?;
  assert_eq!(
    reg.installed("demo_ext").expect("installed").schema,
    "analytics"
  );

  assert!(
    reg
      .resolve_op("%%", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
  assert!(reg.resolve_type("demo_int").is_some());

  assert!(reg.drop_extension_with_host("demo_ext", false, Some(&mut sql_host))?);
  assert_eq!(sql_host.installed_flag, "false");
  assert!(reg.resolve_func("demo_double", 1).is_none());
  Ok(())
}
