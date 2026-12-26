//! Integration tests covering `anydb_spi_plugin` and `anydb_mock_plugin` contracts.

use anydb_mock_plugin::{MockPlugin, MockPluginHost, MockPluginRegistry, conformance};
use anydb_spi_plugin::{
  PgPlugin, PluginCatalogView, PluginErr, PluginFuncDef, PluginGucDef, PluginHost,
  PluginIndexAmDef, PluginManifest, PluginOpDef, PluginOutCol, PluginRegistryView, PluginResult,
  PluginScope, PluginSetBuf, PluginSqlResult, PluginSqlRow, PluginTypeDef, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId};
use hio_sync::AbortToken;

const ARG_INT4: &[SqlType] = &[SqlType::Int4];
const ARG_INT4_PAIR: &[SqlType] = &[SqlType::Int4, SqlType::Int4];
const OUT_PAIR: &[PluginOutCol] = &[
  PluginOutCol::static_def("idx", SqlType::Int4),
  PluginOutCol::static_def("val", SqlType::Text),
];

fn add_i32(arg_li: &[Datum<'_>], token: AbortToken) -> PluginResult<OwnedDatum> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  match (arg_li.first(), arg_li.get(1)) {
    (Some(Datum::Int4(lhs)), Some(Datum::Int4(rhs))) => Ok(OwnedDatum::Int4(lhs + rhs)),
    _ => Err(PluginErr::UnsupportedType(
      "expected two int4 values".into(),
    )),
  }
}

fn expand_rows(
  arg_li: &[Datum<'_>],
  token: AbortToken,
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  if token.is_aborted() {
    return Err(PluginErr::Aborted);
  }
  let Some(Datum::Int4(cnt)) = arg_li.first() else {
    return Err(PluginErr::UnsupportedType("expected int4 count".into()));
  };
  let rows = (*cnt).max(0) as usize;
  out.reserve_rows(rows, 2);
  for idx in 0..(*cnt).max(0) {
    out.push_row_2(
      OwnedDatum::Int4(idx),
      OwnedDatum::Text(format!("row_{idx}").into_boxed_str()),
    )?;
  }
  Ok(())
}

fn build_demo_plugin() -> PluginResult<MockPlugin> {
  let manifest = PluginManifest::static_simple("demo_ext", "1.0", "demo extension");
  let add_fn = PluginFuncDef::static_scalar("demo_add", ARG_INT4_PAIR, SqlType::Int4)
    .with_volatility(PluginVolatility::Immutable);
  let gen_fn = PluginFuncDef::static_set("demo_rows", ARG_INT4, SqlType::Int4, OUT_PAIR)
    .with_volatility(PluginVolatility::Volatile);
  let plugin = MockPlugin::new(manifest)
    .with_scalar(add_fn, add_i32)
    .with_set(gen_fn, expand_rows)
    .with_op(PluginOpDef::static_binary(
      "+#",
      Some(SqlType::Int4),
      SqlType::Int4,
      SqlType::Int4,
      "demo_add",
    ))
    .with_type(PluginTypeDef::static_def(
      "demo_num",
      SqlType::Int4,
      false,
      None,
      None,
    ))
    .with_guc(PluginGucDef::static_def(
      "demo_ext.threshold",
      "0.5",
      "match threshold",
    ))
    .with_index_am(PluginIndexAmDef::static_def("demo_am", &[]));
  Ok(plugin)
}

#[test]
fn plugin_err_diag_preserves_message() {
  let diag = PluginErr::diag("22023", "bad value");
  assert_eq!(diag.to_string(), "bad value");
}

#[test]
fn host_guc_sql_and_abort_token() {
  let tenant = TenantId::new(7).expect("non-zero tenant");
  let db = DatabaseId::new(42);
  let mut host = MockPluginHost::new(tenant, db).with_gen(3);

  assert_eq!(host.tenant_id(), tenant);
  assert_eq!(host.db_id(), db);
  assert_eq!(host.scope(), PluginScope::with_gen(tenant, db, 3));

  host.set_guc("Demo_Ext.Threshold", "0.8");
  assert_eq!(host.get_guc("demo_ext.threshold").as_deref(), Some("0.8"));

  host.push_sql_reply(Ok(PluginSqlResult {
    col_name_li: vec!["x".into()],
    col_ty_li: vec![SqlType::Int4],
    row_li: vec![PluginSqlRow {
      value_li: vec![OwnedDatum::Int4(9)],
    }],
    affected_row_cnt: 1,
  }));
  let res = host.exec_sql("SELECT 9 AS x", true, 10).expect("exec_sql");
  assert_eq!(res.affected_row_cnt, 1);
  assert_eq!(host.sql_log_li().len(), 1);
  assert!(host.sql_log_li()[0].read_only);

  let tok = host.abort_token();
  assert!(!tok.is_aborted());
  host.trigger_abort();
  assert!(tok.is_aborted());
  assert_eq!(host.exec_sql("SELECT 1", true, 0), Err(PluginErr::Aborted));
}

#[test]
fn registry_lookup_and_guc_mutation() {
  let tenant = TenantId::new(1).expect("root tenant");
  let scope = PluginScope::with_gen(tenant, DatabaseId::new(5), 2);
  let plugin = build_demo_plugin().expect("build demo plugin");
  let mut registry = MockPluginRegistry::new(scope);
  registry.register_plugin(&plugin);

  assert_eq!(registry.active_scope(), scope);
  let manifest = registry.manifest("DEMO_EXT").expect("manifest");
  assert_eq!(manifest.default_version.as_ref(), "1.0");
  assert!(registry.resolve_func("demo_add", 2).is_some());
  assert!(registry.resolve_func("demo_add", 1).is_none());
  assert!(!registry.func_returns_set("demo_add", 2));
  assert!(registry.func_returns_set("demo_rows", 1));
  assert!(
    registry
      .resolve_func_typed("demo_add", ARG_INT4_PAIR)
      .is_some()
  );
  assert!(
    registry
      .resolve_op("+#", Some(SqlType::Int4), SqlType::Int4)
      .is_some()
  );
  assert!(registry.resolve_type("DEMO_NUM").is_some());
  assert_eq!(
    registry.get_guc("demo_ext.threshold").as_deref(),
    Some("0.5")
  );
  registry.set_guc("demo_ext.threshold", "0.75");
  assert_eq!(
    registry.get_guc("demo_ext.threshold").as_deref(),
    Some("0.75")
  );
}

#[test]
fn plugin_lifecycle_and_function_invocation() {
  let mut plugin = build_demo_plugin().expect("build demo plugin");

  let tenant = TenantId::new(3).expect("non-zero tenant");
  let mut host = MockPluginHost::new(tenant, DatabaseId::new(11));

  plugin.on_install(&mut host).expect("install");
  assert_eq!(plugin.install_cnt(), 1);
  assert_eq!(host.get_guc("demo_ext.threshold").as_deref(), Some("0.5"));

  let sum = plugin
    .invoke_scalar("demo_add", &[Datum::Int4(19), Datum::Int4(23)], &mut host)
    .expect("invoke demo_add");
  assert_eq!(sum, OwnedDatum::Int4(42));

  let null_res = plugin
    .invoke_scalar("demo_add", &[Datum::Null, Datum::Int4(5)], &mut host)
    .expect("strict null");
  assert_eq!(null_res, OwnedDatum::Null);

  assert!(matches!(
    plugin.invoke_scalar("demo_add", &[Datum::Int4(1)], &mut host),
    Err(PluginErr::ArityMismatch {
      expected: 2,
      actual: 1
    })
  ));

  let mut set_buf = PluginSetBuf::new();
  plugin
    .invoke_set("demo_rows", &[Datum::Int4(2)], &mut host, &mut set_buf)
    .expect("invoke demo_rows");
  assert_eq!(set_buf.row_cnt(), 2);
  assert_eq!(plugin.call_cnt(), 3);

  plugin.on_drop(&mut host).expect("drop");
  assert_eq!(plugin.drop_cnt(), 1);

  host.trigger_abort();
  assert_eq!(
    plugin.invoke_scalar("demo_add", &[Datum::Int4(1), Datum::Int4(2)], &mut host),
    Err(PluginErr::Aborted)
  );
}

#[test]
fn plugin_conformance_suite_passes() {
  let tenant = TenantId::new(17).expect("non-zero tenant");
  let db = DatabaseId::new(8);
  let scope = PluginScope::with_gen(tenant, db, 4);
  let mut host = MockPluginHost::new(tenant, db).with_gen(4);
  conformance::check_plugin_host(&mut host, tenant, db).expect("plugin host conformance");

  let mut plugin = build_demo_plugin().expect("build demo plugin");
  let mut registry = MockPluginRegistry::new(scope);
  registry.register_plugin(&plugin);
  conformance::check_plugin_catalog_view(
    &registry,
    "demo_ext",
    "demo_add",
    ARG_INT4_PAIR,
    "demo_ext.threshold",
  )
  .expect("plugin catalog view conformance");
  conformance::check_plugin_registry_view(
    &mut registry,
    "demo_ext",
    "demo_add",
    ARG_INT4_PAIR,
    "demo_ext.threshold",
    scope,
  )
  .expect("plugin registry view conformance");

  let set_arg = [Datum::Int4(2)];
  conformance::check_pg_plugin(
    &mut plugin,
    &mut host,
    "demo_add",
    &[Datum::Int4(10), Datum::Int4(32)],
    &OwnedDatum::Int4(42),
    Some(("demo_rows", &set_arg)),
  )
  .expect("pg plugin conformance");
}

#[test]
fn rl3_06_overloaded_scalar_and_set_handlers_dispatch_by_arity() {
  fn unary_bias(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    match arg_li.first() {
      Some(Datum::Int4(v)) => Ok(OwnedDatum::Int4(v + 10)),
      _ => Err(PluginErr::UnsupportedType("expected int4".into())),
    }
  }

  fn binary_mul(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    match (arg_li.first(), arg_li.get(1)) {
      (Some(Datum::Int4(lhs)), Some(Datum::Int4(rhs))) => Ok(OwnedDatum::Int4(lhs * rhs)),
      _ => Err(PluginErr::UnsupportedType("expected two int4".into())),
    }
  }

  fn variadic_sum(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    let mut sum = 0_i32;
    for datum in arg_li {
      match datum {
        Datum::Int4(v) => sum += *v,
        _ => return Err(PluginErr::UnsupportedType("expected int4".into())),
      }
    }
    Ok(OwnedDatum::Int4(sum))
  }

  fn set_one(arg_li: &[Datum<'_>], _token: AbortToken, out: &mut PluginSetBuf) -> PluginResult<()> {
    let owned: Vec<OwnedDatum> = arg_li.iter().map(Datum::to_owned).collect();
    out.push_row_slice(&owned)
  }

  fn set_two(arg_li: &[Datum<'_>], _token: AbortToken, out: &mut PluginSetBuf) -> PluginResult<()> {
    out.push_row_1(arg_li[0].to_owned())?;
    out.push_row_1(arg_li[1].to_owned())
  }

  const ARG_INT4_TRIPLE: &[SqlType] = &[SqlType::Int4, SqlType::Int4, SqlType::Int4];
  let mut var_fn = PluginFuncDef::static_scalar("poly_fn", ARG_INT4_TRIPLE, SqlType::Int4)
    .with_volatility(PluginVolatility::Immutable);
  var_fn.variadic = true;
  let plugin = MockPlugin::new(PluginManifest::static_simple(
    "overload_ext",
    "1.0",
    "overload test",
  ))
  .with_scalar(
    PluginFuncDef::static_scalar("poly_fn", ARG_INT4, SqlType::Int4)
      .with_volatility(PluginVolatility::Immutable),
    unary_bias,
  )
  .with_scalar(
    PluginFuncDef::static_scalar("poly_fn", ARG_INT4_PAIR, SqlType::Int4)
      .with_volatility(PluginVolatility::Immutable),
    binary_mul,
  )
  .with_scalar(var_fn, variadic_sum)
  .with_set(
    PluginFuncDef::static_set("poly_set", ARG_INT4, SqlType::Int4, OUT_PAIR)
      .with_volatility(PluginVolatility::Immutable),
    set_one,
  )
  .with_set(
    PluginFuncDef::static_set("poly_set", ARG_INT4_PAIR, SqlType::Int4, OUT_PAIR)
      .with_volatility(PluginVolatility::Immutable),
    set_two,
  );

  let tenant = TenantId::new(1).expect("tenant");
  let mut host = MockPluginHost::new(tenant, DatabaseId::new(1));

  // Previously the 2-arg registration silently overwrote the 1-arg handler.
  assert_eq!(
    plugin
      .invoke_scalar("POLY_FN", &[Datum::Int4(5)], &mut host)
      .expect("1-arg overload"),
    OwnedDatum::Int4(15)
  );
  assert_eq!(
    plugin
      .invoke_scalar("poly_fn", &[Datum::Int4(5), Datum::Int4(6)], &mut host)
      .expect("2-arg overload"),
    OwnedDatum::Int4(30)
  );
  assert_eq!(
    plugin
      .invoke_scalar(
        "poly_fn",
        &[
          Datum::Int4(1),
          Datum::Int4(2),
          Datum::Int4(3),
          Datum::Int4(4)
        ],
        &mut host,
      )
      .expect("variadic >=3-arg overload"),
    OwnedDatum::Int4(10)
  );
  assert!(matches!(
    plugin.invoke_scalar("poly_fn", &[], &mut host),
    Err(PluginErr::ArityMismatch {
      expected: 1,
      actual: 0
    })
  ));
  assert!(matches!(
    plugin.invoke_scalar("poly_set", &[Datum::Int4(1)], &mut host),
    Err(PluginErr::NotFound(_))
  ));

  let mut set_buf = PluginSetBuf::new();
  plugin
    .invoke_set("poly_set", &[Datum::Int4(7)], &mut host, &mut set_buf)
    .expect("1-arg set overload");
  assert_eq!(set_buf.to_rows(), vec![vec![OwnedDatum::Int4(7)]]);
  plugin
    .invoke_set(
      "POLY_SET",
      &[Datum::Int4(7), Datum::Int4(8)],
      &mut host,
      &mut set_buf,
    )
    .expect("2-arg set overload");
  assert_eq!(
    set_buf.to_rows(),
    vec![vec![OwnedDatum::Int4(7)], vec![OwnedDatum::Int4(8)]]
  );
}

#[test]
fn r2l3_04_same_arity_different_type_overloads_coexist_and_dispatch() {
  fn fmt_int(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    match arg_li.first() {
      Some(Datum::Int4(v)) => Ok(OwnedDatum::Text(format!("int:{v}").into_boxed_str())),
      _ => Err(PluginErr::UnsupportedType("expected int4".into())),
    }
  }

  fn fmt_text(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    match arg_li.first() {
      Some(Datum::Text(s)) => Ok(OwnedDatum::Text(format!("text:{s}").into_boxed_str())),
      _ => Err(PluginErr::UnsupportedType("expected text".into())),
    }
  }

  fn set_int(arg_li: &[Datum<'_>], _token: AbortToken, out: &mut PluginSetBuf) -> PluginResult<()> {
    match arg_li.first() {
      Some(Datum::Int4(v)) => out.push_row_2(OwnedDatum::Int4(*v), OwnedDatum::Text("int".into())),
      _ => Err(PluginErr::UnsupportedType("expected int4".into())),
    }
  }

  fn set_text(
    arg_li: &[Datum<'_>],
    _token: AbortToken,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    match arg_li.first() {
      Some(Datum::Text(s)) => out.push_row_2(
        OwnedDatum::Int4(s.len() as i32),
        OwnedDatum::Text((*s).into()),
      ),
      _ => Err(PluginErr::UnsupportedType("expected text".into())),
    }
  }

  const ARG_TEXT: &[SqlType] = &[SqlType::Text];
  let plugin = MockPlugin::new(PluginManifest::static_simple(
    "typed_overload_ext",
    "1.0",
    "same arity typed overload test",
  ))
  .with_scalar(
    PluginFuncDef::static_scalar("f", ARG_INT4, SqlType::Text)
      .with_volatility(PluginVolatility::Immutable),
    fmt_int,
  )
  .with_scalar(
    PluginFuncDef::static_scalar("f", ARG_TEXT, SqlType::Text)
      .with_volatility(PluginVolatility::Immutable),
    fmt_text,
  )
  .with_set(
    PluginFuncDef::static_set("g", ARG_INT4, SqlType::Int4, OUT_PAIR)
      .with_volatility(PluginVolatility::Immutable),
    set_int,
  )
  .with_set(
    PluginFuncDef::static_set("g", ARG_TEXT, SqlType::Int4, OUT_PAIR)
      .with_volatility(PluginVolatility::Immutable),
    set_text,
  );

  // Coexistence verification: neither f(text) nor g(text) silently overwrote its int4 counterpart.
  assert_eq!(plugin.func_li().len(), 4);
  assert_eq!(plugin.func_li()[0].arg_ty_li.as_ref(), ARG_INT4);
  assert_eq!(plugin.func_li()[1].arg_ty_li.as_ref(), ARG_TEXT);
  assert_eq!(plugin.func_li()[2].arg_ty_li.as_ref(), ARG_INT4);
  assert_eq!(plugin.func_li()[3].arg_ty_li.as_ref(), ARG_TEXT);

  let tenant = TenantId::new(1).expect("tenant");
  let mut host = MockPluginHost::new(tenant, DatabaseId::new(1));

  // Direct invocation dispatches to matching typed overloads cleanly.
  assert_eq!(
    plugin
      .invoke_scalar("f", &[Datum::Int4(42)], &mut host)
      .expect("f(int4)"),
    OwnedDatum::Text("int:42".into())
  );
  assert_eq!(
    plugin
      .invoke_scalar("F", &[Datum::Text("abc")], &mut host)
      .expect("f(text)"),
    OwnedDatum::Text("text:abc".into())
  );

  let mut set_buf = PluginSetBuf::new();
  plugin
    .invoke_set("g", &[Datum::Int4(7)], &mut host, &mut set_buf)
    .expect("g(int4)");
  assert_eq!(
    set_buf.to_rows(),
    vec![vec![OwnedDatum::Int4(7), OwnedDatum::Text("int".into())]]
  );
  plugin
    .invoke_set("G", &[Datum::Text("ok")], &mut host, &mut set_buf)
    .expect("g(text)");
  assert_eq!(
    set_buf.to_rows(),
    vec![vec![OwnedDatum::Int4(2), OwnedDatum::Text("ok".into())]]
  );

  // Registry lookup also preserves both typed descriptors.
  let scope = PluginScope::with_gen(tenant, DatabaseId::new(1), 1);
  let mut registry = MockPluginRegistry::new(scope);
  registry.register_plugin(&plugin);
  assert!(registry.resolve_func_typed("f", ARG_INT4).is_some());
  assert!(registry.resolve_func_typed("f", ARG_TEXT).is_some());
}

#[test]
fn r5l3_05_non_variadic_overload_beats_earlier_variadic_overload() -> PluginResult<()> {
  fn var_i32(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    let mut sum = 100_i32;
    for datum in arg_li {
      let Datum::Int4(v) = datum else {
        return Err(PluginErr::UnsupportedType("expected int4".into()));
      };
      sum += *v;
    }
    Ok(OwnedDatum::Int4(sum))
  }

  fn exact_i32(arg_li: &[Datum<'_>], _token: AbortToken) -> PluginResult<OwnedDatum> {
    let Some(Datum::Int4(v)) = arg_li.first() else {
      return Err(PluginErr::UnsupportedType("expected int4".into()));
    };
    Ok(OwnedDatum::Int4(*v + 1))
  }

  fn var_set(arg_li: &[Datum<'_>], _token: AbortToken, out: &mut PluginSetBuf) -> PluginResult<()> {
    out.push_row_2(
      OwnedDatum::Text("variadic".into()),
      OwnedDatum::Int4(arg_li.len() as i32),
    )
  }

  fn exact_set(
    arg_li: &[Datum<'_>],
    _token: AbortToken,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    out.push_row_2(
      OwnedDatum::Text("exact".into()),
      OwnedDatum::Int4(arg_li.len() as i32),
    )
  }

  const ARG_INT4_TEXT: &[SqlType] = &[SqlType::Int4, SqlType::Text];
  let mut var_fn = PluginFuncDef::static_scalar("f", ARG_INT4, SqlType::Int4)
    .with_volatility(PluginVolatility::Immutable);
  var_fn.variadic = true;
  let exact_fn = PluginFuncDef::static_scalar("f", ARG_INT4, SqlType::Int4)
    .with_volatility(PluginVolatility::Immutable);

  let mut var_set_def = PluginFuncDef::static_set("s", ARG_INT4, SqlType::Text, OUT_PAIR)
    .with_volatility(PluginVolatility::Immutable);
  var_set_def.variadic = true;
  let exact_set_def = PluginFuncDef::static_set("s", ARG_INT4, SqlType::Text, OUT_PAIR)
    .with_volatility(PluginVolatility::Immutable);

  let mixed_var_fn = PluginFuncDef::static_scalar("g", ARG_INT4_TEXT, SqlType::Text)
    .with_volatility(PluginVolatility::Immutable)
    .with_variadic(true);

  let plugin = MockPlugin::new(PluginManifest::static_simple(
    "var_prio_ext",
    "1.0",
    "variadic priority test",
  ))
  .with_scalar(var_fn, var_i32)
  .with_scalar(exact_fn, exact_i32)
  .with_set(var_set_def, var_set)
  .with_set(exact_set_def, exact_set)
  .with_scalar(mixed_var_fn, var_i32);

  let Some(tenant) = TenantId::new(1) else {
    return Err(PluginErr::InvalidDef("non-zero tenant".into()));
  };
  let db = DatabaseId::new(1);
  let mut host = MockPluginHost::new(tenant, db);

  assert_eq!(
    plugin.invoke_scalar("f", &[Datum::Int4(5)], &mut host)?,
    OwnedDatum::Int4(6)
  );
  assert_eq!(
    plugin.invoke_scalar("f", &[Datum::Int4(5), Datum::Int4(6)], &mut host)?,
    OwnedDatum::Int4(111)
  );

  let mut set_buf = PluginSetBuf::new();
  plugin.invoke_set("s", &[Datum::Int4(7)], &mut host, &mut set_buf)?;
  assert_eq!(
    set_buf.to_rows(),
    vec![vec![OwnedDatum::Text("exact".into()), OwnedDatum::Int4(1)]]
  );
  plugin.invoke_set(
    "s",
    &[Datum::Int4(7), Datum::Int4(8)],
    &mut host,
    &mut set_buf,
  )?;
  assert_eq!(
    set_buf.to_rows(),
    vec![vec![
      OwnedDatum::Text("variadic".into()),
      OwnedDatum::Int4(2),
    ]]
  );

  let mut registry = MockPluginRegistry::new(PluginScope::new(tenant, db));
  registry.register_plugin(&plugin);

  let Some(resolved_1) = registry.resolve_func("f", 1) else {
    return Err(PluginErr::NotFound("f/1".into()));
  };
  assert!(!resolved_1.variadic);
  let Some(resolved_typed_1) = registry.resolve_func_typed("f", &[SqlType::Int4]) else {
    return Err(PluginErr::NotFound("f(int4)".into()));
  };
  assert!(!resolved_typed_1.variadic);

  let Some(resolved_2) = registry.resolve_func("f", 2) else {
    return Err(PluginErr::NotFound("f/2".into()));
  };
  assert!(resolved_2.variadic);
  let Some(resolved_typed_2) = registry.resolve_func_typed("f", &[SqlType::Int4, SqlType::Int4])
  else {
    return Err(PluginErr::NotFound("f(int4, int4)".into()));
  };
  assert!(resolved_typed_2.variadic);
  assert!(
    registry
      .resolve_func_typed("f", &[SqlType::Int4, SqlType::Text])
      .is_none()
  );

  assert!(
    registry
      .resolve_func_typed("g", &[SqlType::Int4, SqlType::Text])
      .is_some()
  );
  assert!(
    registry
      .resolve_func_typed("g", &[SqlType::Int4, SqlType::Text, SqlType::Text])
      .is_some()
  );
  assert!(
    registry
      .resolve_func_typed("g", &[SqlType::Int4, SqlType::Text, SqlType::Int4])
      .is_none()
  );

  let mut mixed_set_reg = MockPluginRegistry::new(PluginScope::new(tenant, db));
  let mut var_scalar = PluginFuncDef::static_scalar("h", ARG_INT4, SqlType::Int4);
  var_scalar.variadic = true;
  let exact_set_only = PluginFuncDef::static_set("h", ARG_INT4, SqlType::Int4, OUT_PAIR);
  mixed_set_reg.register_func(var_scalar);
  mixed_set_reg.register_func(exact_set_only);
  assert!(mixed_set_reg.func_returns_set("h", 1));
  assert!(!mixed_set_reg.func_returns_set("h", 2));
  Ok(())
}

#[test]
fn r5l3_05_register_plugin_and_register_func_deduplicate_by_signature() -> PluginResult<()> {
  let Some(tenant) = TenantId::new(2) else {
    return Err(PluginErr::InvalidDef("non-zero tenant".into()));
  };
  let scope = PluginScope::new(tenant, DatabaseId::new(9));
  let plugin = build_demo_plugin()?;
  let mut registry = MockPluginRegistry::new(scope);

  registry.register_plugin(&plugin);
  let initial_func_cnt = registry.func_cnt();
  let initial_op_cnt = registry.op_cnt();
  assert_eq!(initial_func_cnt, 2);
  assert_eq!(initial_op_cnt, 1);

  registry.register_plugin(&plugin);
  assert_eq!(registry.func_cnt(), initial_func_cnt);
  assert_eq!(registry.op_cnt(), initial_op_cnt);

  registry.register_func(
    PluginFuncDef::static_scalar("demo_add", ARG_INT4_PAIR, SqlType::Int8)
      .with_volatility(PluginVolatility::Volatile),
  );
  assert_eq!(registry.func_cnt(), initial_func_cnt);
  let Some(updated_fn) = registry.resolve_func("demo_add", 2) else {
    return Err(PluginErr::NotFound("demo_add".into()));
  };
  assert_eq!(updated_fn.ret_ty, SqlType::Int8);

  registry.register_func(
    PluginFuncDef::static_scalar("demo_add", ARG_INT4_PAIR, SqlType::Int4).with_variadic(true),
  );
  assert_eq!(registry.func_cnt(), initial_func_cnt + 1);

  registry.register_op(PluginOpDef::static_binary(
    "+#",
    Some(SqlType::Int4),
    SqlType::Int4,
    SqlType::Int8,
    "demo_add_v2",
  ));
  assert_eq!(registry.op_cnt(), initial_op_cnt);
  let Some(updated_op) = registry.resolve_op("+#", Some(SqlType::Int4), SqlType::Int4) else {
    return Err(PluginErr::NotFound("+#".into()));
  };
  assert_eq!(updated_op.func_name.as_ref(), "demo_add_v2");
  Ok(())
}

#[test]
fn r5l3_05_host_exec_sql_tightens_empty_queue_errors() -> PluginResult<()> {
  let Some(tenant) = TenantId::new(5) else {
    return Err(PluginErr::InvalidDef("non-zero tenant".into()));
  };
  let db = DatabaseId::new(12);

  let mut default_host = MockPluginHost::new(tenant, db);
  assert_eq!(
    default_host.exec_sql("SELECT 1", true, 1)?,
    PluginSqlResult::default()
  );

  let mut strict_host = MockPluginHost::new(tenant, db).with_strict_sql_reply(true);
  assert!(matches!(
    strict_host.exec_sql("SELECT 1", true, 1),
    Err(PluginErr::ScriptExec(_))
  ));

  strict_host.push_sql_reply(Ok(PluginSqlResult::default()));
  assert_eq!(
    strict_host.exec_sql("SELECT 1", true, 1)?,
    PluginSqlResult::default()
  );
  assert!(matches!(
    strict_host.exec_sql("SELECT 2", true, 1),
    Err(PluginErr::ScriptExec(_))
  ));

  let mut configured_host = MockPluginHost::new(tenant, db);
  configured_host.push_sql_reply(Ok(PluginSqlResult {
    col_name_li: vec!["ok".into()],
    col_ty_li: vec![SqlType::Bool],
    row_li: vec![PluginSqlRow {
      value_li: vec![OwnedDatum::Bool(true)],
    }],
    affected_row_cnt: 1,
  }));
  assert_eq!(
    configured_host
      .exec_sql("SELECT true", true, 1)?
      .affected_row_cnt,
    1
  );
  assert!(matches!(
    configured_host.exec_sql("SELECT 2", true, 1),
    Err(PluginErr::ScriptExec(_))
  ));
  Ok(())
}
