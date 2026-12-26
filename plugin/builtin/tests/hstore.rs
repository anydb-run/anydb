//! Integration tests for the built-in `hstore` extension.

use core::slice::from_ref;

use anydb_plugin_core::{
  LocalPluginCallCtx, PluginRegistry,
  array::{SqlArray, SqlArrayBuilder, SqlArrayRef},
  err_sqlstate,
  jsonb::try_jsonb_to_string,
  sqlstate::{SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_SYNTAX_ERROR},
};
use anydb_spi_plugin::PluginSetBuf;
use anydb_spi_type::{OwnedDatum, SqlType};
/// PostgreSQL `null_value_not_allowed`.
const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";

use anydb_plugin::HstorePlugin;

fn registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(HstorePlugin);
  registry
    .install_builtin("hstore", None, None, false, false)
    .unwrap();
  registry
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> OwnedDatum {
  let mut ctx = LocalPluginCallCtx::default();
  registry
    .resolve_func(name, arg_li.len())
    .unwrap()
    .eval_scalar(arg_li, &mut ctx)
    .unwrap()
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn text_of(datum: &OwnedDatum) -> &str {
  match datum {
    OwnedDatum::Text(value) => value.as_ref(),
    _ => panic!("expected text datum"),
  }
}

fn hstore_in(registry: &PluginRegistry, raw: &str) -> String {
  let out = eval(registry, "hstore_in", &[text(raw)]);
  text_of(&out).to_owned()
}

fn array(value_li: &[Option<&str>]) -> OwnedDatum {
  let has_null = value_li.iter().any(Option::is_none);
  let blob_hint: usize = value_li.iter().flatten().map(|value| value.len()).sum();
  let mut builder =
    SqlArrayBuilder::with_capacity(SqlType::Text, value_li.len(), has_null, blob_hint).unwrap();
  for value in value_li {
    match value {
      Some(item) => builder.push_varlen_bytes(item.as_bytes()).unwrap(),
      None => builder.push_null().unwrap(),
    }
  }
  OwnedDatum::Array(builder.finish().unwrap())
}

fn jsonb_text(datum: OwnedDatum) -> String {
  match datum {
    OwnedDatum::Jsonb(doc) => try_jsonb_to_string(doc.as_view()).unwrap(),
    _ => panic!("expected jsonb datum"),
  }
}

#[test]
fn parser_matches_pg_grammar() {
  let registry = registry();
  for (raw, expected) in [
    ("", ""),
    (" \t\n", ""),
    ("a=>b", r#""a"=>"b""#),
    (" a => b ", r#""a"=>"b""#),
    (r"\=a=>q=w", r#""=a"=>"q=w""#),
    (r#""=a"=>q\=w"#, r#""=a"=>"q=w""#),
    (r#""\"a"=>q>w"#, r#""\"a"=>"q>w""#),
    (r#"\"a=>q"w"#, r#""\"a"=>"q\"w""#),
    ("a,b=>1", r#""a,b"=>"1""#),
    (",a=>1", r#"",a"=>"1""#),
    ("a=>q=w", r#""a"=>"q=w""#),
    ("a=>,", r#""a"=>",""#),
    ("a=>=x", r#""a"=>"=x""#),
    ("aa=>NuLl", r#""aa"=>NULL"#),
    (r#"aa=>"NuLl""#, r#""aa"=>"NuLl""#),
    ("NULL=>1", r#""NULL"=>"1""#),
    ("aa=>b, c=>d , b=>16", r#""b"=>"16", "c"=>"d", "aa"=>"b""#),
  ] {
    assert_eq!(hstore_in(&registry, raw), expected, "input {raw:?}");
  }
}

#[test]
fn parser_rejects_invalid_input() {
  let registry = registry();
  for raw in ["  =>null", "a=b", "aa=>\"", "a,b", "a=>, b=>2"] {
    let mut ctx = LocalPluginCallCtx::default();
    let err = registry
      .resolve_func("hstore_in", 1)
      .unwrap()
      .eval_scalar(&[text(raw)], &mut ctx)
      .unwrap_err();
    assert_eq!(err_sqlstate(&err), SQLSTATE_SYNTAX_ERROR, "input {raw:?}");
  }
  let mut ctx = LocalPluginCallCtx::default();
  let err = registry
    .resolve_func("hstore_in", 1)
    .unwrap()
    .eval_scalar(&[text("a=>\\")], &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_SYNTAX_ERROR);
}

#[test]
fn hstore_kv_is_not_strict() {
  let registry = registry();
  assert_eq!(
    text_of(&eval(&registry, "hstore", &[text("b"), OwnedDatum::Null])),
    r#""b"=>NULL"#
  );
  assert_eq!(
    eval(&registry, "hstore", &[OwnedDatum::Null, text("x")]),
    OwnedDatum::Null
  );
  assert_eq!(
    text_of(&eval(&registry, "hstore", &[text("k"), text("v")])),
    r#""k"=>"v""#
  );
}

#[test]
fn avals_preserve_null_and_akeys_is_sorted() {
  let registry = registry();
  let raw = text(r#"a=>NULL, b=>"""#);
  let value = eval(&registry, "avals", from_ref(&raw));
  let OwnedDatum::Array(value_li) = value else {
    panic!("expected text array");
  };
  let value_li = SqlArrayRef::from_ref(value_li.as_view()).unwrap();
  assert_eq!(value_li.len(), 2);
  assert!(value_li.is_null(0));
  assert_eq!(value_li.get_str(1), Some(""));

  let key = eval(&registry, "akeys", &[raw]);
  let OwnedDatum::Array(key_li) = key else {
    panic!("expected text array");
  };
  let key_li = SqlArrayRef::from_ref(key_li.as_view()).unwrap();
  assert_eq!(key_li.get_str(0), Some("a"));
  assert_eq!(key_li.get_str(1), Some("b"));
}

#[test]
fn hstore_from_array_validates_shape_and_type() {
  let registry = registry();
  let odd = OwnedDatum::Array(SqlArray::from_text_slice(&["a"]).unwrap());
  let mut ctx = LocalPluginCallCtx::default();
  assert!(
    registry
      .resolve_func("hstore", 1)
      .unwrap()
      .eval_scalar(&[odd], &mut ctx)
      .is_err()
  );

  let matrix =
    OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, b"{{a,b,c},{d,e,f}}").unwrap());
  assert!(
    registry
      .resolve_func("hstore", 1)
      .unwrap()
      .eval_scalar(&[matrix], &mut ctx)
      .is_err()
  );

  let cube = OwnedDatum::Array(
    SqlArray::parse_pg_text(SqlType::Text, b"{{{\"a\",\"1\"}},{{\"b\",\"2\"}}}").unwrap(),
  );
  assert!(
    registry
      .resolve_func("hstore", 1)
      .unwrap()
      .eval_scalar(&[cube], &mut ctx)
      .is_err()
  );

  let int_array = OwnedDatum::Array(SqlArray::from_i32_slice(&[1, 2]).unwrap());
  let err = registry
    .resolve_func("hstore", 1)
    .unwrap()
    .eval_scalar(&[int_array], &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_DATATYPE_MISMATCH);

  let null_key = array(&[None, Some("v")]);
  let err = registry
    .resolve_func("hstore", 1)
    .unwrap()
    .eval_scalar(&[null_key], &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_NULL_VALUE_NOT_ALLOWED);

  let pair_li = array(&[Some("a"), Some("1"), Some("b"), None]);
  assert_eq!(
    text_of(
      &registry
        .resolve_func("hstore", 1)
        .unwrap()
        .eval_scalar(&[pair_li], &mut ctx)
        .unwrap()
    ),
    r#""a"=>"1", "b"=>NULL"#
  );

  let two_col =
    OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, b"{{a,1},{b,2}}").unwrap());
  assert_eq!(
    text_of(
      &registry
        .resolve_func("hstore", 1)
        .unwrap()
        .eval_scalar(&[two_col], &mut ctx)
        .unwrap()
    ),
    r#""a"=>"1", "b"=>"2""#
  );
}

#[test]
fn slice_rejects_non_text_and_ignores_null_key() {
  let registry = registry();
  let hs = text(r#"a=>1, b=>2"#);
  let mut ctx = LocalPluginCallCtx::default();
  let err = registry
    .resolve_func("slice", 2)
    .unwrap()
    .eval_scalar(
      &[
        hs.clone(),
        OwnedDatum::Array(SqlArray::from_i32_slice(&[1]).unwrap()),
      ],
      &mut ctx,
    )
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_DATATYPE_MISMATCH);

  let key_li = array(&[None, Some("a"), Some("missing")]);
  let sliced = registry
    .resolve_func("slice", 2)
    .unwrap()
    .eval_scalar(&[hs.clone(), key_li], &mut ctx)
    .unwrap();
  assert_eq!(text_of(&sliced), r#""a"=>"1""#);

  let missing = array(&[Some("missing")]);
  let sliced = registry
    .resolve_func("slice", 2)
    .unwrap()
    .eval_scalar(&[hs.clone(), missing], &mut ctx)
    .unwrap();
  assert_eq!(text_of(&sliced), "");

  let key_matrix = OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, b"{{b,x}}").unwrap());
  let sliced = registry
    .resolve_func("slice_array", 2)
    .unwrap()
    .eval_scalar(&[hs, key_matrix], &mut ctx)
    .unwrap();
  let OwnedDatum::Array(sliced) = sliced else {
    panic!("expected text array");
  };
  let sliced = SqlArrayRef::from_ref(sliced.as_view()).unwrap();
  assert_eq!(sliced.ndim(), 2);
  assert_eq!(sliced.dim_len(0), Some(1));
  assert_eq!(sliced.dim_len(1), Some(2));
  assert_eq!(sliced.get_str(0), Some("2"));
  assert!(sliced.is_null(1));
}

#[test]
fn exists_any_all_handle_null_and_empty_key() {
  let registry = registry();
  let hs = text(r#"a=>1, b=>2"#);
  let mut ctx = LocalPluginCallCtx::default();
  let mut eval_bool = |key_li: &[Option<&str>], func: &str| {
    let out = registry
      .resolve_func(func, 2)
      .unwrap()
      .eval_scalar(&[hs.clone(), array(key_li)], &mut ctx)
      .unwrap();
    matches!(out, OwnedDatum::Bool(true))
  };
  assert!(eval_bool(&[Some("c"), Some("a")], "exists_any"));
  assert!(!eval_bool(&[Some("c")], "exists_any"));
  assert!(!eval_bool(&[], "exists_any"));
  assert!(eval_bool(&[Some("a"), Some("b")], "exists_all"));
  assert!(!eval_bool(&[Some("a"), Some("c")], "exists_all"));
  assert!(eval_bool(&[], "exists_all"));
  assert!(eval_bool(&[None, Some("a")], "exists_any"));
  assert!(eval_bool(&[None], "exists_all"));
}

#[test]
fn contains_contained_and_concat_preserve_null_semantic() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let mut call = |func: &str, left: &str, right: &str| {
    registry
      .resolve_func(func, 2)
      .unwrap()
      .eval_scalar(&[text(left), text(right)], &mut ctx)
      .unwrap()
  };
  assert_eq!(
    call("hs_contains", r#"a=>1, b=>2"#, r#"a=>1"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    call("hs_contains", r#"a=>1, b=>2"#, r#"a=>3"#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    call("hs_contains", r#"a=>NULL"#, r#"a=>NULL"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    call("hs_contains", r#"a=>NULL"#, r#"a=>"""#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    call("hs_contained", r#"a=>1"#, r#"a=>1, b=>2"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    text_of(&call("hs_concat", r#"a=>1, b=>2"#, r#"b=>3, c=>4"#)),
    r#""a"=>"1", "b"=>"3", "c"=>"4""#
  );
}

#[test]
fn fetchval_and_defined_distinguish_null_from_text() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let hs = text(r#"aa=>NULL, bb=>"NULL""#);
  let mut fetch = |key: &str| {
    registry
      .resolve_func("fetchval", 2)
      .unwrap()
      .eval_scalar(&[hs.clone(), text(key)], &mut ctx)
      .unwrap()
  };
  assert_eq!(fetch("aa"), OwnedDatum::Null);
  assert_eq!(fetch("bb"), text("NULL"));
  assert_eq!(fetch("cc"), OwnedDatum::Null);

  let mut defined = |key: &str| {
    registry
      .resolve_func("defined", 2)
      .unwrap()
      .eval_scalar(&[hs.clone(), text(key)], &mut ctx)
      .unwrap()
  };
  assert_eq!(defined("aa"), OwnedDatum::Bool(false));
  assert_eq!(defined("bb"), OwnedDatum::Bool(true));
  assert_eq!(defined("cc"), OwnedDatum::Bool(false));
}

#[test]
fn json_conversions_use_shared_escaping() {
  let registry = registry();
  let hs = text("a=>1, b=>NULL, c=>\"x\ny\"");
  let mut ctx = LocalPluginCallCtx::default();
  let json = registry
    .resolve_func("hstore_to_json", 1)
    .unwrap()
    .eval_scalar(from_ref(&hs), &mut ctx)
    .unwrap();
  assert_eq!(text_of(&json), r#"{"a":"1","b":null,"c":"x\ny"}"#);

  let loose_input = text(r#"a=>1, b=>t, c=>f, d=>01, e=>x"#);
  let loose = registry
    .resolve_func("hstore_to_json_loose", 1)
    .unwrap()
    .eval_scalar(&[loose_input], &mut ctx)
    .unwrap();
  assert_eq!(
    text_of(&loose),
    r#"{"a":1,"b":true,"c":false,"d":"01","e":"x"}"#
  );

  let jsonb = registry
    .resolve_func("hstore_to_jsonb", 1)
    .unwrap()
    .eval_scalar(&[hs], &mut ctx)
    .unwrap();
  assert_eq!(jsonb_text(jsonb), r#"{"a":"1","b":null,"c":"x\ny"}"#);

  let loose_input = text(r#"a=>1, b=>t, c=>f, d=>01"#);
  let looseb = registry
    .resolve_func("hstore_to_jsonb_loose", 1)
    .unwrap()
    .eval_scalar(&[loose_input], &mut ctx)
    .unwrap();
  assert_eq!(jsonb_text(looseb), r#"{"a":1,"b":true,"c":false,"d":"01"}"#);
}

#[test]
fn hstore_to_array_and_matrix_keep_null() {
  let registry = registry();
  let hs = text(r#"a=>1, b=>NULL"#);
  let mut ctx = LocalPluginCallCtx::default();
  let flat = registry
    .resolve_func("hstore_to_array", 1)
    .unwrap()
    .eval_scalar(from_ref(&hs), &mut ctx)
    .unwrap();
  let OwnedDatum::Array(flat) = flat else {
    panic!("expected text array");
  };
  let flat = SqlArrayRef::from_ref(flat.as_view()).unwrap();
  assert_eq!(flat.ndim(), 1);
  assert_eq!(flat.len(), 4);
  assert_eq!(flat.get_str(0), Some("a"));
  assert_eq!(flat.get_str(1), Some("1"));
  assert_eq!(flat.get_str(2), Some("b"));
  assert!(flat.is_null(3));

  let matrix = registry
    .resolve_func("hstore_to_matrix", 1)
    .unwrap()
    .eval_scalar(&[hs], &mut ctx)
    .unwrap();
  let OwnedDatum::Array(matrix) = matrix else {
    panic!("expected text array");
  };
  let matrix = SqlArrayRef::from_ref(matrix.as_view()).unwrap();
  assert_eq!(matrix.ndim(), 2);
  assert_eq!(matrix.dim_len(0), Some(2));
  assert_eq!(matrix.dim_len(1), Some(2));
  assert!(matrix.is_null(3));
}

#[test]
fn ops_and_index_access_methods_are_registered() {
  let registry = registry();
  let expect_op = |symbol: &str, left: Option<SqlType>, right: SqlType, func: &str| {
    let op = registry.resolve_op(symbol, left, right).unwrap();
    assert_eq!(op.func_name, func);
  };
  expect_op("->", Some(SqlType::Text), SqlType::Text, "fetchval");
  expect_op("->", Some(SqlType::Text), SqlType::AnyArray, "slice_array");
  expect_op("?", Some(SqlType::Text), SqlType::Text, "exist");
  expect_op("?|", Some(SqlType::Text), SqlType::AnyArray, "exists_any");
  expect_op("?&", Some(SqlType::Text), SqlType::AnyArray, "exists_all");
  expect_op("%%", None, SqlType::Text, "hstore_to_array");
  expect_op("%#", None, SqlType::Text, "hstore_to_matrix");

  let ty = registry.resolve_type("hstore").unwrap();
  assert_eq!(ty.input_func.as_deref(), Some("hstore_in"));
  assert_eq!(ty.output_func.as_deref(), Some("hstore_out"));
  assert_eq!(
    registry.resolve_func("hstore_in", 1).map(|f| f.ret_ty),
    Some(SqlType::Text)
  );
  assert_eq!(
    registry.resolve_func("hstore_out", 1).map(|f| f.ret_ty),
    Some(SqlType::Text)
  );

  let gin = registry.index_am("gin").unwrap();
  assert!(gin.opclass_li.iter().any(|name| name == "gin_hstore_ops"));
  let gist = registry.index_am("gist").unwrap();
  assert!(gist.opclass_li.iter().any(|name| name == "gist_hstore_ops"));
}

#[test]
fn handlers_reject_wrong_arity() {
  let registry = registry();
  assert!(registry.resolve_func("exist", 1).is_none());
  let def = registry.resolve_func("exist", 2).unwrap();
  let mut ctx = LocalPluginCallCtx::default();
  assert!(def.handler.call_scalar(&def.name, &[], &mut ctx).is_err());
  assert!(
    def
      .handler
      .call_scalar(&def.name, &[text("a=>1").as_datum()], &mut ctx)
      .is_err()
  );
}

#[test]
fn flat_1d_text_array_without_dim_header_constructs_and_slices_hstore() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let flat = SqlArray::from_text_slice(&["a", "1", "b", "hello"]).expect("1D text array");
  let hstore = registry
    .resolve_func("hstore", 1)
    .unwrap()
    .eval_scalar(&[OwnedDatum::Array(flat)], &mut ctx)
    .expect("hstore(ARRAY[...])");
  let fetched = registry
    .resolve_func("fetchval", 2)
    .unwrap()
    .eval_scalar(&[hstore.clone(), OwnedDatum::Text("b".into())], &mut ctx)
    .expect("fetchval('b')");
  assert_eq!(fetched, OwnedDatum::Text("hello".into()));

  let slice_keys = SqlArray::from_text_slice(&["b"]).expect("1D slice key array");
  let sliced = registry
    .resolve_func("slice", 2)
    .unwrap()
    .eval_scalar(&[hstore, OwnedDatum::Array(slice_keys)], &mut ctx)
    .expect("slice(hstore, ARRAY['b'])");
  let slice_fetched = registry
    .resolve_func("fetchval", 2)
    .unwrap()
    .eval_scalar(&[sliced, OwnedDatum::Text("b".into())], &mut ctx)
    .expect("fetchval('b') after slice");
  assert_eq!(slice_fetched, OwnedDatum::Text("hello".into()));
}

#[test]
fn rv3_01_hstore_set_buf_flat_emission_and_reuse() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let mut pairs = String::new();
  for idx in 0..10_000_usize {
    if idx > 0 {
      pairs.push(',');
    }
    pairs.push_str(&format!("k{idx:05}=>v{idx}"));
  }
  let big = OwnedDatum::Text(pairs.into_boxed_str());

  let each_fn = registry.resolve_func("each", 1).expect("each");
  let skeys_fn = registry.resolve_func("skeys", 1).expect("skeys");
  let svals_fn = registry.resolve_func("svals", 1).expect("svals");

  let mut buf = PluginSetBuf::new();
  each_fn
    .eval_set(from_ref(&big), &mut ctx, &mut buf)
    .expect("each 10000 rows");
  assert_eq!(buf.row_cnt(), 10_000);
  assert_eq!(buf.col_cnt(), 2);
  assert_eq!(
    buf.row_at(0),
    Some(
      &[
        OwnedDatum::Text("k00000".into()),
        OwnedDatum::Text("v0".into())
      ][..]
    )
  );
  let cap_after_big = buf.cell_li.capacity();

  let small = text("a=>1, b=>NULL");
  each_fn
    .eval_set(from_ref(&small), &mut ctx, &mut buf)
    .expect("each 2 rows");
  assert_eq!(buf.row_cnt(), 2);
  assert_eq!(buf.col_cnt(), 2);
  assert_eq!(buf.cell_li.capacity(), cap_after_big);
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("a".into()), OwnedDatum::Text("1".into())],
      vec![OwnedDatum::Text("b".into()), OwnedDatum::Null],
    ]
  );

  skeys_fn
    .eval_set(from_ref(&small), &mut ctx, &mut buf)
    .expect("skeys");
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Text("b".into())],
    ]
  );

  svals_fn
    .eval_set(from_ref(&small), &mut ctx, &mut buf)
    .expect("svals");
  assert_eq!(
    buf.to_rows(),
    vec![vec![OwnedDatum::Text("1".into())], vec![OwnedDatum::Null]]
  );
}
