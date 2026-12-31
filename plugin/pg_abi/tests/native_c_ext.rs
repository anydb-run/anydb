//! End-to-end integration tests loading a real compiled C `.so` PostgreSQL 19 V1 extension.

use anydb_spi_plugin::PluginSetBuf;
pub mod fixture_path;

use core::mem::size_of;
use std::{
  borrow::Cow,
  env::temp_dir,
  error::Error as StdError,
  fs::{create_dir_all, remove_dir_all, write},
  path::Path,
  thread::Builder,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_pg_abi::{
  AbiScope, CFuncSpec, ControlInstallReq, FunctionCallInfoBaseData, NullableDatum, PgAbiHost,
  error::AbiError,
};
use anydb_plugin_core::{
  ExtName, LocalPluginCallCtx, PluginFuncDef, PluginRegistry, SQLSTATE_INVALID_PARAMETER_VALUE,
  SqlArray, err_sqlstate,
};
use anydb_spi_plugin::{
  PluginHost, PluginResult as SpiResult, PluginScope, PluginSqlResult, PluginSqlRow,
  PluginVolatility,
};
use anydb_spi_type::{DatabaseId, OwnedDatum, SqlType, TenantId};
use hio_sync::{AbortSource, AbortToken};
use ihash::HashMap;

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn tid(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant id")
}

fn did(raw: u64) -> DatabaseId {
  DatabaseId::new(raw)
}

/// Scope installed around every C ABI call from this test binary.
fn test_scope() -> AbiScope {
  AbiScope::new(tid(1), did(1))
}

struct MockSqlHost {
  executed_sql_li: Vec<String>,
  registry: PluginRegistry,
  abi: PgAbiHost,
}

impl MockSqlHost {
  fn new(so_dir: &Path) -> Self {
    let mut abi = PgAbiHost::new();
    abi.add_search_dir(so_dir);
    Self {
      executed_sql_li: Vec::new(),
      registry: PluginRegistry::new(),
      abi,
    }
  }
}

impl PluginHost for MockSqlHost {
  fn tenant_id(&self) -> TenantId {
    test_scope().plugin.tenant_id
  }

  fn db_id(&self) -> DatabaseId {
    test_scope().plugin.db_id
  }

  fn scope(&self) -> PluginScope {
    test_scope().plugin
  }

  fn exec_sql(&mut self, sql: &str, _read_only: bool, _max_row: u64) -> SpiResult<PluginSqlResult> {
    self.executed_sql_li.push(sql.to_owned());
    let trimmed = sql.trim();
    if trimmed.to_ascii_uppercase().starts_with("CREATE FUNCTION") {
      // Minimal parser for fixture script `CREATE FUNCTION name(...) RETURNS ... AS 'path', 'sym' LANGUAGE C ...`
      if let Some(func) = parse_fixture_create_fn(trimmed, &mut self.abi, &mut self.registry) {
        self.registry.register_func(func);
      }
      return Ok(PluginSqlResult::default());
    }
    if trimmed.eq_ignore_ascii_case("SELECT count(*) FROM items") {
      return Ok(PluginSqlResult {
        col_name_li: vec![Box::from("count")],
        col_ty_li: vec![SqlType::Int4],
        row_li: vec![PluginSqlRow {
          value_li: vec![OwnedDatum::Int4(42)],
        }],
        affected_row_cnt: 1,
      });
    }
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<Cow<'_, str>> {
    self.registry.get_guc(name).map(Cow::Borrowed)
  }

  fn set_guc(&mut self, name: &str, value: &str) {
    let _ = self.abi.update_guc(name, value);
    self.registry.set_guc(name, value);
  }

  fn abort_token(&self) -> AbortToken {
    AbortSource::new().token()
  }
}

fn parse_fixture_create_fn(
  sql: &str,
  abi: &mut PgAbiHost,
  reg: &mut PluginRegistry,
) -> Option<PluginFuncDef> {
  let after_kw = sql.split_once("FUNCTION")?.1.trim();
  let paren_idx = after_kw.find('(')?;
  let fn_name = after_kw[..paren_idx].trim();
  let ret_part = sql.split_once("RETURNS")?.1.split("AS").next()?.trim();
  let (returns_set, ret_ty_name) = if let Some(rest) = ret_part.strip_prefix("SETOF ") {
    (true, rest.trim())
  } else {
    (false, ret_part)
  };
  let ret_ty = match ret_ty_name {
    "int4" => SqlType::Int4,
    "text" => SqlType::Text,
    _ => SqlType::Text,
  };
  let arg_str = after_kw[paren_idx + 1..after_kw.find(')')?].trim();
  let arg_ty_li = if arg_str.is_empty() {
    Vec::new()
  } else {
    arg_str
      .split(',')
      .map(|part| match part.trim() {
        "int4" => SqlType::Int4,
        "text" => SqlType::Text,
        _ => SqlType::Text,
      })
      .collect()
  };
  let as_part = sql.split("AS ").nth(1)?.split("LANGUAGE").next()?.trim();
  let mut q_li = as_part
    .split('\'')
    .enumerate()
    .filter_map(|(i, s)| (i % 2 == 1).then_some(s));
  let mod_path = q_li.next()?;
  let link_sym = q_li.next()?;
  abi
    .load_c_func(
      CFuncSpec {
        sql_name: fn_name,
        mod_spec: mod_path,
        link_symbol: link_sym,
        arg_ty_li,
        ret_ty,
        strict: true,
        returns_set,
        volatility: PluginVolatility::Immutable,
        scope: test_scope(),
      },
      reg,
    )
    .ok()
}

#[test]
fn abi_struct_layout_matches_pg19() {
  assert_eq!(size_of::<NullableDatum>(), 16);
  assert_eq!(size_of::<FunctionCallInfoBaseData>(), 32);
}

#[test]
fn native_c_so_v1_guc_varlena_array_ereport_srf_and_spi() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  assert!(
    so_path.is_file(),
    "fixture .so missing at {}",
    so_path.display()
  );
  let so_path_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;

  let stamp = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
  let tmp_dir = temp_dir().join(format!("anydb_abi_test_{stamp}"));
  create_dir_all(&tmp_dir)?;

  let control_txt = format!(
    "comment = 'C ABI fixture'\ndefault_version = '1.0'\nrelocatable = true\nmodule_pathname = '{}'\n",
    so_path.display()
  );
  let sql_txt = String::from(
    "-- fixture script\n\
     CREATE FUNCTION c_add_mul(int4, int4) RETURNS int4 AS 'MODULE_PATHNAME', 'add_mul' LANGUAGE C STRICT;\n\
     CREATE FUNCTION c_gen_squares(int4) RETURNS SETOF int4 AS 'MODULE_PATHNAME', 'gen_squares' LANGUAGE C STRICT;\n\
     CREATE FUNCTION c_spi_eval_int(text) RETURNS int4 AS 'MODULE_PATHNAME', 'spi_eval_int' LANGUAGE C STRICT;\n",
  );
  write(tmp_dir.join("c_ext_fixture.control"), control_txt)?;
  write(tmp_dir.join("c_ext_fixture--1.0.sql"), sql_txt)?;

  let fixture_dir = so_path.parent().ok_or("fixture path has no parent")?;
  let mut host = MockSqlHost::new(&tmp_dir);
  host.abi.add_search_dir(fixture_dir);

  // 1. Install via .control + --1.0.sql script.
  let mut install_abi = PgAbiHost::new();
  install_abi.add_search_dir(&tmp_dir);
  install_abi.add_search_dir(fixture_dir);
  let mut tmp_reg = PluginRegistry::new();
  let installed = install_abi.install_control_extension(
    ControlInstallReq {
      name: "c_ext_fixture",
      schema: Some("public"),
      version: None,
      cascade: false,
    },
    &mut host,
    &mut tmp_reg,
  )?;
  assert_eq!(installed.version, "1.0");
  assert_eq!(host.executed_sql_li.len(), 3);

  // Check _PG_init registered custom GUC default = "10".
  assert_eq!(
    host.registry.get_guc("c_ext_fixture.multiplier"),
    Some("10")
  );

  // 2. Call scalar C function add_mul(3, 4) -> (3 + 4) * 10 = 70.
  let add_fn = host
    .registry
    .resolve_func("c_add_mul", 2)
    .cloned()
    .expect("add_mul");
  let srf_fn = host
    .registry
    .resolve_func("c_gen_squares", 1)
    .cloned()
    .expect("gen_squares");
  let spi_fn = host
    .registry
    .resolve_func("c_spi_eval_int", 1)
    .cloned()
    .expect("spi_eval_int");

  // Also load text/array/error functions directly via PgAbiHost.
  let fmt_fn = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "c_fmt_greeting",
      mod_spec: so_path_str,
      link_symbol: "fmt_greeting",
      arg_ty_li: vec![SqlType::Text],
      ret_ty: SqlType::Text,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let sum_arr_fn = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "c_sum_int4_array",
      mod_spec: so_path_str,
      link_symbol: "sum_int4_array",
      arg_ty_li: vec![SqlType::AnyArray],
      ret_ty: SqlType::Int4,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let mk_arr_fn = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "c_make_int4_array",
      mod_spec: so_path_str,
      link_symbol: "make_int4_array",
      arg_ty_li: vec![SqlType::Int4],
      ret_ty: SqlType::AnyArray,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;
  let err_fn = host.abi.load_c_func(
    CFuncSpec {
      sql_name: "c_fail_with_code",
      mod_spec: so_path_str,
      link_symbol: "fail_with_code",
      arg_ty_li: vec![SqlType::Text],
      ret_ty: SqlType::Void,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Volatile,
      scope: test_scope(),
    },
    &mut host.registry,
  )?;

  {
    assert_eq!(
      add_fn
        .invoke_scalar(
          &borrow_args(&[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]),
          &mut host
        )
        .map_err(AbiError::from)?,
      OwnedDatum::Int4(70)
    );

    // Mutate custom GUC and re-verify!
    host.set_guc("c_ext_fixture.multiplier", "3");
    assert_eq!(
      add_fn
        .invoke_scalar(
          &borrow_args(&[OwnedDatum::Int4(3), OwnedDatum::Int4(4)]),
          &mut host
        )
        .map_err(AbiError::from)?,
      OwnedDatum::Int4(21)
    );

    // 3. StringInfo + text_to_cstring + cstring_to_text_with_len
    assert_eq!(
      fmt_fn
        .invoke_scalar(&borrow_args(&[OwnedDatum::Text("anydb".into())]), &mut host)
        .map_err(AbiError::from)?,
      OwnedDatum::Text("hello, anydb (mult=3)!".into())
    );

    // 4. ArrayType roundtrip (construct_array_builtin & deconstruct_array_builtin)
    let made = mk_arr_fn
      .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(4)]), &mut host)
      .map_err(AbiError::from)?;
    assert_eq!(
      made,
      OwnedDatum::Array(SqlArray::from_i32_slice(&[10, 20, 30, 40]).unwrap())
    );
    let sum = sum_arr_fn
      .invoke_scalar(&borrow_args(&[made]), &mut host)
      .map_err(AbiError::from)?;
    assert_eq!(sum, OwnedDatum::Int4(100));

    // 5. ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(...)) sigsetjmp recovery
    let err = err_fn
      .invoke_scalar(&borrow_args(&[OwnedDatum::Text("boom".into())]), &mut host)
      .expect_err("expected PG ereport error");
    assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);
    assert!(err.to_string().contains("bad fixture input: boom"));

    // 6. Set-Returning Function (init_MultiFuncCall / per_MultiFuncCall / end_MultiFuncCall)
    let mut srf_buf = PluginSetBuf::new();
    srf_fn
      .invoke_set(
        &borrow_args(&[OwnedDatum::Int4(4)]),
        &mut host,
        &mut srf_buf,
      )
      .map_err(AbiError::from)?;
    assert_eq!(
      srf_buf.to_rows(),
      vec![
        vec![OwnedDatum::Int4(1)],
        vec![OwnedDatum::Int4(4)],
        vec![OwnedDatum::Int4(9)],
        vec![OwnedDatum::Int4(16)],
      ]
    );

    // 7. SPI_connect / SPI_execute / SPI_getvalue / SPI_finish
    let spi_res = spi_fn
      .invoke_scalar(
        &borrow_args(&[OwnedDatum::Text("SELECT count(*) FROM items".into())]),
        &mut host,
      )
      .map_err(AbiError::from)?;
    assert_eq!(spi_res, OwnedDatum::Int4(42));
  }

  let _ = remove_dir_all(&tmp_dir);
  let _ = AbiError::ControlParse(String::new());
  Ok(())
}

/// `SPI_freetuptable` must clear the exported `SPI_tuptable` so extension code
/// never observes a freed table.
#[test]
fn spi_freetuptable_clears_published_pointer() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = so_path.parent().ok_or("fixture path has no parent")?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(fixture_dir);
  let mut registry = PluginRegistry::new();
  let free_fn = abi.load_c_func(
    CFuncSpec {
      sql_name: "c_spi_free_tuptable",
      mod_spec: so_path_str,
      link_symbol: "spi_free_tuptable_clears",
      arg_ty_li: Vec::new(),
      ret_ty: SqlType::Int4,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope: test_scope(),
    },
    &mut registry,
  )?;
  let mut host = MockSqlHost::new(fixture_dir);
  assert_eq!(
    free_fn
      .invoke_scalar(&borrow_args(&[]), &mut host)
      .map_err(AbiError::from)?,
    OwnedDatum::Int4(1)
  );
  Ok(())
}

/// Loading one library into a second scope must install only that library's
/// GUCs with their defaults, never another org's current value.
#[test]
fn library_guc_registration_stays_in_the_loading_scope() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = so_path.parent().ok_or("fixture path has no parent")?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(fixture_dir);
  let mut registry = PluginRegistry::new();
  let scope_a = PluginScope::new(tid(1), did(1));
  let scope_b = PluginScope::new(tid(2), did(2));
  let spec = |scope| CFuncSpec {
    sql_name: "c_add_mul",
    mod_spec: so_path_str,
    link_symbol: "add_mul",
    arg_ty_li: vec![SqlType::Int4, SqlType::Int4],
    ret_ty: SqlType::Int4,
    strict: true,
    returns_set: false,
    volatility: PluginVolatility::Immutable,
    scope,
  };

  registry.set_scope(scope_a);
  abi.load_c_func(spec(AbiScope::new(tid(1), did(1))), &mut registry)?;
  assert_eq!(
    registry.get_guc_in(scope_a, "c_ext_fixture.multiplier"),
    Some("10")
  );
  assert!(
    registry
      .get_guc_in(scope_b, "c_ext_fixture.multiplier")
      .is_none()
  );

  assert!(abi.update_guc("c_ext_fixture.multiplier", "3").unwrap());
  registry.set_guc_in(scope_a, "c_ext_fixture.multiplier", "3");

  registry.set_scope(scope_b);
  abi.load_c_func(spec(AbiScope::new(tid(2), did(2))), &mut registry)?;
  assert_eq!(
    registry.get_guc_in(scope_b, "c_ext_fixture.multiplier"),
    Some("10"),
    "the second scope inherited another org's value"
  );
  assert_eq!(
    registry.get_guc_in(scope_a, "c_ext_fixture.multiplier"),
    Some("3"),
    "the first scope's value changed while loading another scope"
  );
  Ok(())
}

/// Two sessions sharing one `.so` must each see their own GUC value on every
/// native call, even after the other session updated the C global.
#[test]
fn native_calls_restore_the_calling_session_guc() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = so_path.parent().ok_or("fixture path has no parent")?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(fixture_dir);
  let mut registry = PluginRegistry::new();
  let load = |abi: &mut PgAbiHost,
              registry: &mut PluginRegistry,
              sql_name: &str,
              scope: AbiScope|
   -> Result<PluginFuncDef, Box<dyn StdError>> {
    Ok(abi.load_c_func(
      CFuncSpec {
        sql_name,
        mod_spec: so_path_str,
        link_symbol: "add_mul",
        arg_ty_li: vec![SqlType::Int4, SqlType::Int4],
        ret_ty: SqlType::Int4,
        strict: true,
        returns_set: false,
        volatility: PluginVolatility::Immutable,
        scope,
      },
      registry,
    )?)
  };
  let func_a = load(
    &mut abi,
    &mut registry,
    "c_add_mul_a",
    AbiScope::new(tid(1), did(1)),
  )?;
  let func_b = load(
    &mut abi,
    &mut registry,
    "c_add_mul_b",
    AbiScope::new(tid(2), did(2)),
  )?;
  let mut map_a = HashMap::default();
  map_a.insert(ExtName::new("c_ext_fixture.multiplier"), String::from("3"));
  let mut map_b = HashMap::default();
  map_b.insert(ExtName::new("c_ext_fixture.multiplier"), String::from("7"));
  let mut host_a = LocalPluginCallCtx::new(&mut map_a);
  let mut host_b = LocalPluginCallCtx::new(&mut map_b);
  let arg_li = [OwnedDatum::Int4(1), OwnedDatum::Int4(2)];

  assert_eq!(
    func_a
      .invoke_scalar(&borrow_args(&arg_li), &mut host_a)
      .map_err(AbiError::from)?,
    OwnedDatum::Int4(9)
  );
  assert_eq!(
    func_b
      .invoke_scalar(&borrow_args(&arg_li), &mut host_b)
      .map_err(AbiError::from)?,
    OwnedDatum::Int4(21)
  );
  assert_eq!(
    func_a
      .invoke_scalar(&borrow_args(&arg_li), &mut host_a)
      .map_err(AbiError::from)?,
    OwnedDatum::Int4(9),
    "the first session observed the second session's GUC value"
  );
  Ok(())
}

/// `SetConfigOption` called from extension code must update the calling
/// session's GUC map, not just the shared C variable.
#[test]
fn c_set_config_option_updates_the_host_guc() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path.to_str().ok_or("fixture path is not valid UTF-8")?;
  let fixture_dir = so_path.parent().ok_or("fixture path has no parent")?;
  let mut abi = PgAbiHost::new();
  abi.add_search_dir(fixture_dir);
  let mut registry = PluginRegistry::new();
  let scope = AbiScope::new(tid(1), did(1));
  let set_fn = abi.load_c_func(
    CFuncSpec {
      sql_name: "c_set_multiplier",
      mod_spec: so_path_str,
      link_symbol: "set_multiplier",
      arg_ty_li: vec![SqlType::Int4],
      ret_ty: SqlType::Int4,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope,
    },
    &mut registry,
  )?;
  let add_fn = abi.load_c_func(
    CFuncSpec {
      sql_name: "c_add_after_set",
      mod_spec: so_path_str,
      link_symbol: "add_mul",
      arg_ty_li: vec![SqlType::Int4, SqlType::Int4],
      ret_ty: SqlType::Int4,
      strict: true,
      returns_set: false,
      volatility: PluginVolatility::Immutable,
      scope,
    },
    &mut registry,
  )?;
  let mut map = HashMap::default();
  map.insert(ExtName::new("c_ext_fixture.multiplier"), String::from("3"));
  let mut host = LocalPluginCallCtx::new(&mut map);

  set_fn
    .invoke_scalar(&borrow_args(&[OwnedDatum::Int4(7)]), &mut host)
    .map_err(AbiError::from)?;
  assert_eq!(
    host.get_guc("c_ext_fixture.multiplier").as_deref(),
    Some("7")
  );
  assert_eq!(
    add_fn
      .invoke_scalar(
        &borrow_args(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)]),
        &mut host
      )
      .map_err(AbiError::from)?,
    OwnedDatum::Int4(21)
  );
  Ok(())
}

/// Concurrent hosts on different worker threads must serialize the shared C
/// globals and cannot observe another session's GUC value.
#[test]
fn concurrent_hosts_do_not_cross_talk() -> Result<(), Box<dyn StdError>> {
  let so_path = fixture_path::fixture_so_path().expect("compiled C fixture must be available");
  let so_path_str = so_path
    .to_str()
    .ok_or("fixture path is not valid UTF-8")?
    .to_owned();
  let fixture_dir = so_path
    .parent()
    .ok_or("fixture path has no parent")?
    .to_path_buf();
  let mut join_li = Vec::new();
  for multiplier in [3_i32, 7, 11] {
    let path = so_path_str.clone();
    let dir = fixture_dir.clone();
    join_li.push(
      Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
          let mut abi = PgAbiHost::new();
          abi.add_search_dir(dir);
          let mut registry = PluginRegistry::new();
          let func = abi
            .load_c_func(
              CFuncSpec {
                sql_name: "c_add_mul",
                mod_spec: &path,
                link_symbol: "add_mul",
                arg_ty_li: vec![SqlType::Int4, SqlType::Int4],
                ret_ty: SqlType::Int4,
                strict: true,
                returns_set: false,
                volatility: PluginVolatility::Immutable,
                scope: test_scope(),
              },
              &mut registry,
            )
            .expect("load concurrent fixture function");
          let mut map = HashMap::default();
          map.insert(
            ExtName::new("c_ext_fixture.multiplier"),
            multiplier.to_string(),
          );
          let mut host = LocalPluginCallCtx::new(&mut map);
          for _ in 0..200 {
            let value = func
              .invoke_scalar(
                &borrow_args(&[OwnedDatum::Int4(1), OwnedDatum::Int4(2)]),
                &mut host,
              )
              .expect("concurrent fixture call");
            assert_eq!(value, OwnedDatum::Int4(3 * multiplier));
          }
        })
        .expect("spawn concurrent host thread"),
    );
  }
  for handle in join_li {
    handle.join().expect("concurrent host thread panicked");
  }
  Ok(())
}
