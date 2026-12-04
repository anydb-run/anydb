//! End-to-end integration tests loading a real compiled C `.so` PostgreSQL 19 V1 extension.

use core::mem::size_of;
use std::{
  env::temp_dir,
  error::Error as StdError,
  fs::{create_dir_all, remove_dir_all, write},
  path::Path,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, PgArray, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
use anydb_pg_abi::{
  CFuncSpec, ControlInstallReq, PgAbiHost,
  abi_types::{FunctionCallInfoBaseData, NullableDatum},
  error::AbiError,
};
use anydb_plugin_spi::{
  PluginCallCtx, PluginFuncDef, PluginRegistry, PluginSqlHost, PluginSqlResult, PluginSqlRow,
  PluginVolatility, Result as SpiResult,
};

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

impl PluginSqlHost for MockSqlHost {
  fn exec_sql(
    &mut self,
    sql: &str,
    _read_only: bool,
    _max_rows: u64,
  ) -> SpiResult<PluginSqlResult> {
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
        col_name_li: vec![String::from("count")],
        col_ty_li: vec![SqlType::Int4],
        row_li: vec![PluginSqlRow {
          value_li: vec![OwnedDatum::Int4(42)],
        }],
        affected_rows: 1,
      });
    }
    Ok(PluginSqlResult::default())
  }

  fn get_guc(&self, name: &str) -> Option<String> {
    self.registry.get_guc(name).map(str::to_owned)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    let _ = self.abi.update_guc(name, value, &mut self.registry);
    self.registry.set_guc(name, value);
    Ok(())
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
      },
      reg,
    )
    .ok()
}

struct HostCallCtx<'a> {
  host: &'a mut MockSqlHost,
}

impl PluginCallCtx for HostCallCtx<'_> {
  fn get_guc(&self, name: &str) -> Option<String> {
    self.host.get_guc(name)
  }

  fn set_guc(&mut self, name: &str, value: &str) -> SpiResult<()> {
    self.host.set_guc(name, value)
  }

  fn exec_sql(&mut self, sql: &str, read_only: bool, max_rows: u64) -> SpiResult<PluginSqlResult> {
    self.host.exec_sql(sql, read_only, max_rows)
  }
}

#[test]
fn abi_struct_layout_matches_pg19() {
  assert_eq!(size_of::<NullableDatum>(), 16);
  assert_eq!(size_of::<FunctionCallInfoBaseData>(), 32);
}

#[test]
fn native_c_so_v1_guc_varlena_array_ereport_srf_and_spi() -> Result<(), Box<dyn StdError>> {
  let Some(so_path) = PgAbiHost::fixture_so_path() else {
    return Ok(());
  };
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

  let mut host = MockSqlHost::new(&tmp_dir);

  // 1. Install via .control + --1.0.sql script.
  let mut install_abi = PgAbiHost::new();
  install_abi.add_search_dir(&tmp_dir);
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
    },
    &mut host.registry,
  )?;

  {
    let mut ctx = HostCallCtx { host: &mut host };
    assert_eq!(
      add_fn
        .eval_scalar(&[OwnedDatum::Int4(3), OwnedDatum::Int4(4)], &mut ctx)
        .map_err(AbiError::from)?,
      OwnedDatum::Int4(70)
    );

    // Mutate custom GUC and re-verify!
    ctx
      .set_guc("c_ext_fixture.multiplier", "3")
      .map_err(AbiError::from)?;
    assert_eq!(
      add_fn
        .eval_scalar(&[OwnedDatum::Int4(3), OwnedDatum::Int4(4)], &mut ctx)
        .map_err(AbiError::from)?,
      OwnedDatum::Int4(21)
    );

    // 3. StringInfo + text_to_cstring + cstring_to_text_with_len
    assert_eq!(
      fmt_fn
        .eval_scalar(&[OwnedDatum::Text("anydb".into())], &mut ctx)
        .map_err(AbiError::from)?,
      OwnedDatum::Text("hello, anydb (mult=3)!".into())
    );

    // 4. ArrayType roundtrip (construct_array_builtin & deconstruct_array_builtin)
    let made = mk_arr_fn
      .eval_scalar(&[OwnedDatum::Int4(4)], &mut ctx)
      .map_err(AbiError::from)?;
    assert_eq!(
      made,
      OwnedDatum::Array(PgArray::from_i32_slice(&[10, 20, 30, 40]))
    );
    let sum = sum_arr_fn
      .eval_scalar(&[made], &mut ctx)
      .map_err(AbiError::from)?;
    assert_eq!(sum, OwnedDatum::Int4(100));

    // 5. ereport(ERROR, errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg(...)) sigsetjmp recovery
    let err = err_fn
      .eval_scalar(&[OwnedDatum::Text("boom".into())], &mut ctx)
      .expect_err("expected PG ereport error");
    assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
    assert!(err.message.contains("bad fixture input: boom"));

    // 6. Set-Returning Function (init_MultiFuncCall / per_MultiFuncCall / end_MultiFuncCall)
    let rows = srf_fn
      .eval_set(&[OwnedDatum::Int4(4)], &mut ctx)
      .map_err(AbiError::from)?;
    assert_eq!(
      rows,
      vec![
        vec![OwnedDatum::Int4(1)],
        vec![OwnedDatum::Int4(4)],
        vec![OwnedDatum::Int4(9)],
        vec![OwnedDatum::Int4(16)],
      ]
    );

    // 7. SPI_connect / SPI_execute / SPI_getvalue / SPI_finish
    let spi_res = spi_fn
      .eval_scalar(
        &[OwnedDatum::Text("SELECT count(*) FROM items".into())],
        &mut ctx,
      )
      .map_err(AbiError::from)?;
    assert_eq!(spi_res, OwnedDatum::Int4(42));
  }

  let _ = remove_dir_all(&tmp_dir);
  let _ = AbiError::ControlParse(String::new());
  Ok(())
}
