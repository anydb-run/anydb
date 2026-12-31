//! Integration tests for the built-in `anydb_pgext` extension.

use core::slice::from_ref;

use anydb_plugin::PgextPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, PluginFuncHandler, PluginRegistry, err_sqlstate};
use anydb_spi_plugin::{PluginResult, PluginScalarDispatch};
use anydb_spi_type::{OwnedDatum, SqlType};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgextPlugin::new());
  registry
    .install_builtin("anydb_pgext", None, None, false, false)
    .unwrap();
  registry
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
  let mut ctx = LocalPluginCallCtx::default();
  registry
    .resolve_func(name, arg_li.len())
    .unwrap_or_else(|| panic!("missing function {name}"))
    .invoke_scalar(&borrow_args(arg_li), &mut ctx)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn u8(value: u8) -> OwnedDatum {
  OwnedDatum::Uint1(value)
}

fn u32(value: u32) -> OwnedDatum {
  OwnedDatum::Uint4(value)
}

fn u64(value: u64) -> OwnedDatum {
  OwnedDatum::Uint8(value)
}

fn u128(value: u128) -> OwnedDatum {
  OwnedDatum::Uint128(value.into())
}

fn i128(value: i128) -> OwnedDatum {
  OwnedDatum::Int128(value.into())
}

fn sqlstate(result: PluginResult<OwnedDatum>) -> &'static str {
  err_sqlstate(&result.expect_err("expected an error"))
}

#[test]
fn install_registers_manifest_types_and_functions() {
  let registry = registry();
  let manifest = registry.builtin_manifest("anydb_pgext").expect("manifest");
  assert_eq!(manifest.default_version, "0.1.0");
  assert!(!manifest.relocatable);
  assert!(manifest.superuser);

  for (name, base) in [
    ("i8", SqlType::Int1),
    ("u8", SqlType::Uint1),
    ("u16", SqlType::Uint2),
    ("u32", SqlType::Uint4),
    ("u64", SqlType::Uint8),
    ("i128", SqlType::Int128),
    ("u128", SqlType::Uint128),
  ] {
    let ty = registry
      .resolve_type(name)
      .unwrap_or_else(|| panic!("missing type {name}"));
    assert_eq!(ty.base_ty, base);
    let input = format!("{name}_in");
    let output = format!("{name}_out");
    assert_eq!(ty.input_func.as_deref(), Some(input.as_str()));
    assert_eq!(ty.output_func.as_deref(), Some(output.as_str()));
    for func in [
      input,
      output,
      format!("{name}_neg"),
      format!("{name}_not"),
      format!("{name}_hash"),
    ] {
      assert!(
        registry.resolve_func(&func, 1).is_some(),
        "missing function {func}"
      );
    }
    for func in [
      format!("{name}_shl"),
      format!("{name}_shr"),
      format!("{name}_smaller"),
      format!("{name}_larger"),
    ] {
      assert!(
        registry.resolve_func(&func, 2).is_some(),
        "missing function {func}"
      );
    }
  }

  for (name, arg_cnt) in [
    ("u8_u8_pl", 2),
    ("u8_u8_mi", 2),
    ("u8_u8_mul", 2),
    ("u8_u8_div", 2),
    ("u8_u8_mod", 2),
    ("u8_u8_and", 2),
    ("u8_u8_or", 2),
    ("u8_u8_xor", 2),
    ("u8_u8_cmp", 2),
    ("u32_u64_pl", 2),
    ("u64_u32_lt", 2),
    ("u8_to_u128", 1),
    ("u128_to_u8", 1),
    ("int4_to_u32", 1),
    ("u32_to_int8", 1),
  ] {
    let func = registry
      .resolve_func(name, arg_cnt)
      .unwrap_or_else(|| panic!("missing {name}"));
    assert_eq!(func.name.as_ref(), name);
  }
}

#[test]
fn io_accepts_bounds_and_rejects_negative_or_overflow() {
  let registry = registry();
  assert_eq!(
    eval(&registry, "u8_in", &[text("255")]).unwrap(),
    u8(u8::MAX)
  );
  assert_eq!(eval(&registry, "u8_out", &[u8(255)]).unwrap(), text("255"));
  assert_eq!(
    eval(&registry, "u16_in", &[text("65535")]).unwrap(),
    OwnedDatum::Uint2(u16::MAX)
  );
  assert_eq!(
    eval(&registry, "u64_in", &[text("18446744073709551615")]).unwrap(),
    u64(u64::MAX)
  );
  assert_eq!(
    eval(
      &registry,
      "u128_in",
      &[text("340282366920938463463374607431768211455")]
    )
    .unwrap(),
    u128(u128::MAX)
  );
  assert_eq!(
    eval(
      &registry,
      "u128_out",
      &[u128(340282366920938463463374607431768211455)]
    )
    .unwrap(),
    text("340282366920938463463374607431768211455")
  );
  assert_eq!(
    eval(
      &registry,
      "i128_in",
      &[text("-170141183460469231731687303715884105728")]
    )
    .unwrap(),
    i128(i128::MIN)
  );
  assert_eq!(eval(&registry, "u128_in", &[text("0")]).unwrap(), u128(0));

  assert_eq!(sqlstate(eval(&registry, "u8_in", &[text("-1")])), "22P02");
  assert_eq!(sqlstate(eval(&registry, "u8_in", &[text("256")])), "22003");
  assert_eq!(
    sqlstate(eval(&registry, "u32_in", &[text("4294967296")])),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "u128_in",
      &[text("340282366920938463463374607431768211456")]
    )),
    "22003"
  );
}

#[test]
fn arithmetic_and_bitwise_follow_checked_semantics() {
  let registry = registry();
  assert_eq!(
    eval(&registry, "u8_u8_pl", &[u8(200), u8(55)]).unwrap(),
    u8(255)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u8_u8_pl", &[u8(250), u8(10)])),
    "22003"
  );
  assert_eq!(
    eval(&registry, "u8_u8_mi", &[u8(10), u8(3)]).unwrap(),
    u8(7)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u8_u8_mi", &[u8(1), u8(2)])),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(&registry, "u8_u8_div", &[u8(7), u8(0)])),
    "22012"
  );
  assert_eq!(
    eval(&registry, "u64_u64_pl", &[u64(u64::MAX - 1), u64(1)]).unwrap(),
    u64(u64::MAX)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u64_u64_pl", &[u64(u64::MAX), u64(1)])),
    "22003"
  );
  assert_eq!(
    eval(&registry, "u64_u128_pl", &[u64(u64::MAX), u128(1)]).unwrap(),
    u128(u128::from(u64::MAX) + 1)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u128_u128_pl", &[u128(u128::MAX), u128(1)])),
    "22003"
  );
  assert_eq!(
    eval(&registry, "u8_u8_and", &[u8(0b1111_0000), u8(0b1010_1010)]).unwrap(),
    u8(0b1010_0000)
  );
  assert_eq!(
    eval(&registry, "u8_u8_or", &[u8(0b1111_0000), u8(0b0000_1111)]).unwrap(),
    u8(0b1111_1111)
  );
  assert_eq!(
    eval(&registry, "u8_u8_xor", &[u8(1), u8(3)]).unwrap(),
    u8(2)
  );
  assert_eq!(
    eval(
      &registry,
      "u64_shr",
      &[u64(1_u64 << 63), OwnedDatum::Int4(63)]
    )
    .unwrap(),
    u64(1)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u8_shl", &[u8(1), OwnedDatum::Int4(8)])),
    "22023"
  );
  assert_eq!(
    sqlstate(eval(&registry, "u8_shl", &[u8(1), OwnedDatum::Int4(-1)])),
    "22023"
  );
  assert_eq!(eval(&registry, "u8_neg", &[u8(0)]).unwrap(), u8(0));
  assert_eq!(sqlstate(eval(&registry, "u8_neg", &[u8(1)])), "22003");
  assert_eq!(eval(&registry, "u8_not", &[u8(1)]).unwrap(), u8(254));
}

#[test]
fn comparison_and_conversion_functions_preserve_range() {
  let registry = registry();
  assert_eq!(
    eval(&registry, "u8_u32_lt", &[u8(5), u32(300)]).unwrap(),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "u32_u8_gt", &[u32(300), u8(5)]).unwrap(),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "u128_u64_cmp", &[u128(u128::MAX), u64(u64::MAX)]).unwrap(),
    OwnedDatum::Int4(1)
  );
  assert_eq!(
    eval(&registry, "u64_u128_cmp", &[u64(u64::MAX), u128(u128::MAX)]).unwrap(),
    OwnedDatum::Int4(-1)
  );
  assert_eq!(
    eval(&registry, "u8_to_u128", &[u8(255)]).unwrap(),
    u128(255)
  );
  assert_eq!(
    eval(&registry, "u128_to_u8", &[u128(255)]).unwrap(),
    u8(255)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u128_to_u8", &[u128(256)])),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(&registry, "int4_to_u32", &[OwnedDatum::Int4(-1)])),
    "22003"
  );
  assert_eq!(
    eval(&registry, "u64_to_u32", &[u64(4_294_967_295)]).unwrap(),
    u32(u32::MAX)
  );
  assert_eq!(
    sqlstate(eval(&registry, "u64_to_u32", &[u64(4_294_967_296)])),
    "22003"
  );
  assert_eq!(
    eval(&registry, "u128_to_i128", &[u128(i128::MAX as u128)]).unwrap(),
    i128(i128::MAX)
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "u128_to_i128",
      &[u128(i128::MAX as u128 + 1)]
    )),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(&registry, "i128_to_u128", &[i128(-1)])),
    "22003"
  );
  assert_eq!(
    sqlstate(eval(&registry, "int2_to_u8", &[OwnedDatum::Int2(-1)])),
    "22003"
  );
}

#[test]
fn operators_and_aggregate_support_are_registered() {
  let registry = registry();
  let expect_op = |symbol: &str, left: Option<SqlType>, right: SqlType, func: &str| {
    let op = registry
      .resolve_op(symbol, left, right)
      .unwrap_or_else(|| panic!("missing operator {symbol}({left:?},{right:?})"));
    assert_eq!(op.func_name, func);
  };
  expect_op("+", Some(SqlType::Uint1), SqlType::Uint1, "u8_u8_pl");
  expect_op("+", Some(SqlType::Uint8), SqlType::Uint128, "u64_u128_pl");
  expect_op("#", Some(SqlType::Uint1), SqlType::Uint1, "u8_u8_xor");
  expect_op("<", Some(SqlType::Uint4), SqlType::Uint1, "u32_u8_lt");
  expect_op("-", None, SqlType::Uint1, "u8_neg");
  expect_op("~", None, SqlType::Uint128, "u128_not");
  expect_op("<<", Some(SqlType::Uint8), SqlType::Int4, "u64_shl");
  expect_op(">>", Some(SqlType::Uint128), SqlType::Int4, "u128_shr");

  let u8_sum = registry.resolve_func("u8_sum", 2).expect("u8_sum function");
  assert_eq!(u8_sum.ret_ty, SqlType::Uint128);
  assert_eq!(
    u8_sum.arg_ty_li.as_ref(),
    &[SqlType::Uint128, SqlType::Uint1]
  );
  assert_eq!(
    eval(&registry, "u8_sum", &[u128(10), u8(5)]).unwrap(),
    u128(15)
  );
  assert_eq!(
    eval(&registry, "u8_sum", &[OwnedDatum::Null, u8(5)]).unwrap(),
    u128(5)
  );
  assert_eq!(
    eval(&registry, "u8_sum", &[u128(10), OwnedDatum::Null]).unwrap(),
    u128(10)
  );
}

#[test]
fn handlers_reject_wrong_arity_and_non_integer_arguments() {
  let registry = registry();
  let def = registry.resolve_func("u8_u8_pl", 2).unwrap();
  assert!(matches!(
    def.handler,
    PluginFuncHandler::Dispatch(PluginScalarDispatch::Tagged(..))
  ));
  let mut ctx = LocalPluginCallCtx::default();
  assert!(
    def
      .handler
      .call_scalar(&def.name, &[u8(1).as_datum()], &mut ctx)
      .is_err()
  );
  assert!(
    def
      .handler
      .call_scalar(
        &def.name,
        &[text("1").as_datum(), u8(2).as_datum()],
        &mut ctx
      )
      .is_err()
  );
}

#[test]
fn hash16_and_hash32_plugin_roundtrip() {
  let registry = registry();
  assert_eq!(
    registry.resolve_type("hash16").unwrap().base_ty,
    SqlType::Hash16
  );
  assert_eq!(
    registry.resolve_type("hash32").unwrap().base_ty,
    SqlType::Hash32
  );

  let h16_hex = "\\x00112233445566778899aabbccddeeff";
  let h16 = eval(&registry, "hash16_in", &[text(h16_hex)]).unwrap();
  assert_eq!(
    eval(&registry, "hash16_out", from_ref(&h16)).unwrap(),
    text(h16_hex)
  );
  assert_eq!(
    eval(&registry, "hash16_octet_length", from_ref(&h16)).unwrap(),
    OwnedDatum::Int4(16)
  );
  assert_eq!(
    eval(&registry, "hash16_length", from_ref(&h16)).unwrap(),
    OwnedDatum::Int4(16)
  );

  let h16_bytes = eval(&registry, "hash16_to_bytea", from_ref(&h16)).unwrap();
  assert_eq!(
    eval(&registry, "bytea_to_hash16", &[h16_bytes]).unwrap(),
    h16
  );
  let h16_uuid = eval(&registry, "hash16_to_uuid", from_ref(&h16)).unwrap();
  assert_eq!(eval(&registry, "uuid_to_hash16", &[h16_uuid]).unwrap(), h16);
  assert_eq!(
    sqlstate(eval(&registry, "hash16_in", &[text("\\x0011")])),
    "22P02"
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "bytea_to_hash16",
      &[OwnedDatum::Bytea(vec![0; 15].into())]
    )),
    "22023"
  );

  let h32_hex = "\\x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
  let h32 = eval(&registry, "hash32_in", &[text(h32_hex)]).unwrap();
  assert_eq!(
    eval(&registry, "hash32_out", from_ref(&h32)).unwrap(),
    text(h32_hex)
  );
  assert_eq!(
    eval(&registry, "hash32_octet_length", from_ref(&h32)).unwrap(),
    OwnedDatum::Int4(32)
  );
  assert_eq!(
    eval(&registry, "hash32_lt", &[h32.clone(), h32.clone()]).unwrap(),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval(&registry, "hash32_eq", &[h32.clone(), h32.clone()]).unwrap(),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    sqlstate(eval(
      &registry,
      "bytea_to_hash32",
      &[OwnedDatum::Bytea(vec![0; 16].into())]
    )),
    "22023"
  );
}
