//! Integration tests for the built-in `hstore` extension: parser grammar,
//! constructors, array conversions and set-returning functions.

use core::slice::from_ref;

use anydb_plugin::HstorePlugin;
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginRegistry, SQLSTATE_SYNTAX_ERROR, SqlArray, SqlArrayBuilder,
  SqlArrayRef, err_sqlstate,
};
use anydb_spi_plugin::{PluginSetBuf, PluginVolatility};
use anydb_spi_type::{OwnedDatum, SqlType};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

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
  try_eval(registry, name, arg_li, &mut ctx).unwrap()
}

/// Declared type a datum binds as; arrays report their element family.
fn datum_ty(datum: &OwnedDatum) -> SqlType {
  if let OwnedDatum::Array(array) = datum {
    let view = SqlArrayRef::from_ref(array.as_view()).expect("well-formed array");
    return view.elem_type().array_of();
  }
  datum.sql_type().expect("typed argument")
}

/// Evaluates one overload chosen by declared types, so SQL `NULL` arguments
/// keep the signature the binder picked.
fn eval_decl(
  registry: &PluginRegistry,
  name: &str,
  ty_li: &[SqlType],
  arg_li: &[OwnedDatum],
) -> Result<OwnedDatum, anydb_spi_plugin::PluginErr> {
  let mut ctx = LocalPluginCallCtx::default();
  registry
    .resolve_func_typed(name, ty_li)
    .unwrap_or_else(|| panic!("{name} overload for {ty_li:?}"))
    .invoke_scalar(&borrow_args(arg_li), &mut ctx)
}

/// Resolves by exact argument types, since the binder casts to the declared
/// signature before a handler runs.
fn try_eval(
  registry: &PluginRegistry,
  name: &str,
  arg_li: &[OwnedDatum],
  ctx: &mut LocalPluginCallCtx<'_>,
) -> Result<OwnedDatum, anydb_spi_plugin::PluginErr> {
  let ty_li: Vec<SqlType> = arg_li.iter().map(datum_ty).collect();
  let def = registry
    .resolve_func_typed(name, &ty_li)
    .unwrap_or_else(|| panic!("{name} overload for {ty_li:?}"));
  def.invoke_scalar(&borrow_args(arg_li), ctx)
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
  text_of(&eval(registry, "hstore_in", &[text(raw)])).to_owned()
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
    // Value tokens end at the comma delimiter; commas stay key content.
    ("a=>b,,c=>d", r#""a"=>"b", ",c"=>"d""#),
    // Escapes unfold anywhere inside unquoted tokens.
    (r"a\=b=>\,q", r#""a=b"=>",q""#),
  ] {
    assert_eq!(hstore_in(&registry, raw), expected, "input {raw:?}");
  }
}

#[test]
fn parser_rejects_invalid_input() {
  let registry = registry();
  for raw in ["  =>null", "a=b", "aa=>\"", "a=>, b=>2", "a=>b x"] {
    let mut ctx = LocalPluginCallCtx::default();
    let err = registry
      .resolve_func("hstore_in", 1)
      .unwrap()
      .invoke_scalar(&borrow_args(&[text(raw)]), &mut ctx)
      .unwrap_err();
    assert_eq!(err_sqlstate(&err), SQLSTATE_SYNTAX_ERROR, "input {raw:?}");
  }
  // A missing `=>` runs into the end of the string instead of a stray char.
  let mut ctx = LocalPluginCallCtx::default();
  let err = registry
    .resolve_func("hstore_in", 1)
    .unwrap()
    .invoke_scalar(&borrow_args(&[text("a,b")]), &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), SQLSTATE_SYNTAX_ERROR);
  assert!(format!("{err}").contains("unexpected end of string"));
}

#[test]
fn duplicate_keys_keep_the_last_value() {
  let registry = registry();
  // Literal input: the later pair wins.
  assert_eq!(
    hstore_in(&registry, r#"a=>1, b=>2, a=>3"#),
    r#""a"=>"3", "b"=>"2""#
  );
  // Flat array input shares the rule through `hstoreUniquePairs`.
  let pairs = array(&[
    Some("a"),
    Some("1"),
    Some("b"),
    Some("2"),
    Some("a"),
    Some("3"),
  ]);
  assert_eq!(
    text_of(&eval(&registry, "hstore", &[pairs])),
    r#""a"=>"3", "b"=>"2""#
  );
  // Key/value pair arrays dedup the same way.
  let keys = array(&[Some("a"), Some("b"), Some("a")]);
  let values = array(&[Some("1"), Some("2"), Some("3")]);
  assert_eq!(
    text_of(&eval(&registry, "hstore", &[keys, values])),
    r#""a"=>"3", "b"=>"2""#
  );
}

#[test]
fn hstore_kv_is_not_strict() {
  let registry = registry();
  let kv = |key: OwnedDatum, value: OwnedDatum| {
    eval_decl(
      &registry,
      "hstore",
      &[SqlType::Text, SqlType::Text],
      &[key, value],
    )
    .unwrap()
  };
  assert_eq!(text_of(&kv(text("b"), OwnedDatum::Null)), r#""b"=>NULL"#);
  assert_eq!(kv(OwnedDatum::Null, text("x")), OwnedDatum::Null);
  assert_eq!(
    text_of(&eval(&registry, "hstore", &[text("k"), text("v")])),
    r#""k"=>"v""#
  );
  // `tconvert(text, text)` is the legacy alias of `hstore(text, text)`.
  assert_eq!(
    text_of(
      &eval_decl(
        &registry,
        "tconvert",
        &[SqlType::Text, SqlType::Text],
        &[text("b"), OwnedDatum::Null]
      )
      .unwrap()
    ),
    r#""b"=>NULL"#
  );
  let def = registry.resolve_func("tconvert", 2).unwrap();
  assert!(!def.meta.strict);
}

#[test]
fn hstore_pair_arrays_follow_upstream_errors() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let mut call = |keys: OwnedDatum, values: OwnedDatum| {
    let ty_li = [SqlType::TextArray, SqlType::TextArray];
    registry
      .resolve_func_typed("hstore", &ty_li)
      .expect("hstore(text[], text[])")
      .invoke_scalar(&borrow_args(&[keys, values]), &mut ctx)
  };
  // Null key array yields SQL NULL; null value array maps every key to NULL.
  assert_eq!(
    call(OwnedDatum::Null, array(&[Some("a")])).unwrap(),
    OwnedDatum::Null
  );
  assert_eq!(
    text_of(&call(array(&[Some("a"), Some("b")]), OwnedDatum::Null).unwrap()),
    r#""a"=>NULL, "b"=>NULL"#
  );
  // `NULL` elements of the value array become `NULL` values.
  assert_eq!(
    text_of(
      &call(
        array(&[Some("aaa"), Some("bb"), Some("c"), Some("d")]),
        array(&[None, None, None, None])
      )
      .unwrap()
    ),
    r#""c"=>NULL, "d"=>NULL, "bb"=>NULL, "aaa"=>NULL"#
  );
  // Mismatched bounds are rejected like upstream `hstore_from_arrays`.
  let err = call(array(&[Some("a")]), array(&[])).unwrap_err();
  assert!(format!("{err}").contains("arrays must have same bounds"));
  let err = call(array(&[]), array(&[Some("a")])).unwrap_err();
  assert!(format!("{err}").contains("arrays must have same bounds"));
  // Empty key and value arrays build the empty hstore.
  assert_eq!(text_of(&call(array(&[]), array(&[])).unwrap()), "");
}

#[test]
fn hstore_from_array_validates_shape() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let mut call = |raw: OwnedDatum| try_eval(&registry, "hstore", &[raw], &mut ctx);

  let odd = OwnedDatum::Array(SqlArray::from_text_slice(&["a"]).unwrap());
  let err = call(odd).unwrap_err();
  assert!(format!("{err}").contains("array must have even number of elements"));

  let three_col =
    OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, b"{{a,b,c},{d,e,f}}").unwrap());
  let err = call(three_col).unwrap_err();
  assert!(format!("{err}").contains("array must have two columns"));

  let cube = OwnedDatum::Array(
    SqlArray::parse_pg_text(SqlType::Text, b"{{{\"a\",\"1\"}},{{\"b\",\"2\"}}}").unwrap(),
  );
  let err = call(cube).unwrap_err();
  assert!(format!("{err}").contains("wrong number of array subscripts"));

  let null_key = array(&[None, Some("v")]);
  let err = call(null_key).unwrap_err();
  assert!(format!("{err}").contains("null value not allowed for hstore key"));

  // Upstream expected outputs for the accepted shapes.
  let flat = array(&[Some("a"), Some("1"), Some("b"), None]);
  assert_eq!(text_of(&call(flat).unwrap()), r#""a"=>"1", "b"=>NULL"#);
  let two_col =
    OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, b"{{a,1},{b,2}}").unwrap());
  assert_eq!(text_of(&call(two_col).unwrap()), r#""a"=>"1", "b"=>"2""#);
  // Empty (zero-dimensional) arrays build the empty hstore.
  assert_eq!(text_of(&call(array(&[])).unwrap()), "");
}

#[test]
fn akeys_avals_and_out_round_trip() {
  let registry = registry();
  // Stored values are already in canonical `(length, byte)` key order.
  let raw = text(r#"b=>2, aa=>1, cq=>3"#);
  let key = eval(&registry, "akeys", from_ref(&raw));
  let OwnedDatum::Array(key_li) = key else {
    panic!("expected text array");
  };
  let key_li = SqlArrayRef::from_ref(key_li.as_view()).unwrap();
  assert_eq!(key_li.len(), 3);
  // Pairs are ordered by key length first, then by bytes.
  assert_eq!(key_li.get_str(0), Some("b"));
  assert_eq!(key_li.get_str(1), Some("aa"));
  assert_eq!(key_li.get_str(2), Some("cq"));

  let raw_null = text(r#"b=>"", aa=>NULL"#);
  let value = eval(&registry, "avals", from_ref(&raw_null));
  let OwnedDatum::Array(value_li) = value else {
    panic!("expected text array");
  };
  let value_li = SqlArrayRef::from_ref(value_li.as_view()).unwrap();
  assert_eq!(value_li.len(), 2);
  assert_eq!(value_li.get_str(0), Some(""));
  assert!(value_li.is_null(1));

  // Empty hstore produces an empty (zero-dimensional) array.
  let empty = eval(&registry, "akeys", &[text("")]);
  let OwnedDatum::Array(empty) = empty else {
    panic!("expected text array");
  };
  assert_eq!(SqlArrayRef::from_ref(empty.as_view()).unwrap().ndim(), 0);

  // `hstore_out` emits the canonical text the engine stores; `hstore_in`
  // already normalized the literal.
  assert_eq!(
    hstore_in(&registry, r#"aa=>1 , b=>2, cq=>3"#),
    r#""b"=>"2", "aa"=>"1", "cq"=>"3""#
  );
}

#[test]
fn hstore_to_array_and_matrix_keep_null() {
  let registry = registry();
  let hs = text(r#"a=>1, b=>NULL"#);
  let mut ctx = LocalPluginCallCtx::default();
  let flat = registry
    .resolve_func("hstore_to_array", 1)
    .unwrap()
    .invoke_scalar(&borrow_args(from_ref(&hs)), &mut ctx)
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
    .invoke_scalar(&borrow_args(&[hs]), &mut ctx)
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
fn srfs_stream_sorted_keys_values_and_pairs() {
  let registry = registry();
  let hs = text("\"\"=>1, b=>NULL, aaa=>bq");
  let mut ctx = LocalPluginCallCtx::default();
  let mut buf = PluginSetBuf::new();

  let each = registry.resolve_func("each", 1).unwrap();
  each
    .invoke_set(&borrow_args(from_ref(&hs)), &mut ctx, &mut buf)
    .unwrap();
  assert_eq!(buf.col_cnt(), 2);
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("".into()), OwnedDatum::Text("1".into())],
      vec![OwnedDatum::Text("b".into()), OwnedDatum::Null],
      vec![
        OwnedDatum::Text("aaa".into()),
        OwnedDatum::Text("bq".into())
      ],
    ]
  );

  let keys = registry.resolve_func("skeys", 1).unwrap();
  keys
    .invoke_set(&borrow_args(from_ref(&hs)), &mut ctx, &mut buf)
    .unwrap();
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("".into())],
      vec![OwnedDatum::Text("b".into())],
      vec![OwnedDatum::Text("aaa".into())],
    ]
  );

  let values = registry.resolve_func("svals", 1).unwrap();
  values
    .invoke_set(&borrow_args(from_ref(&hs)), &mut ctx, &mut buf)
    .unwrap();
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("1".into())],
      vec![OwnedDatum::Null],
      vec![OwnedDatum::Text("bq".into())],
    ]
  );

  // Empty input yields zero rows for every SRF.
  let empty = text("");
  for name in ["skeys", "svals"] {
    registry
      .resolve_func(name, 1)
      .unwrap()
      .invoke_set(&borrow_args(from_ref(&empty)), &mut ctx, &mut buf)
      .unwrap();
    assert_eq!(buf.row_cnt(), 0, "{name}");
  }
}

#[test]
fn srfs_and_conversions_are_immutable_and_strict() {
  let registry = registry();
  for (name, arity) in [
    ("skeys", 1),
    ("svals", 1),
    ("each", 1),
    ("hstore_to_array", 1),
    ("akeys", 1),
  ] {
    let def = registry.resolve_func(name, arity).unwrap();
    assert_eq!(def.meta.volatility, PluginVolatility::Immutable, "{name}");
    assert!(def.meta.strict, "{name}");
  }
}

#[test]
fn catalog_exposes_types_ops_and_index_ams() {
  let registry = registry();
  let expect_op = |symbol: &str, left: Option<SqlType>, right: SqlType, func: &str| {
    let op = registry.resolve_op(symbol, left, right).unwrap();
    assert_eq!(op.func_name, func, "{symbol}");
  };
  expect_op("->", Some(SqlType::Hstore), SqlType::Text, "fetchval");
  expect_op(
    "->",
    Some(SqlType::Hstore),
    SqlType::TextArray,
    "slice_array",
  );
  expect_op("?", Some(SqlType::Hstore), SqlType::Text, "exist");
  expect_op(
    "?|",
    Some(SqlType::Hstore),
    SqlType::TextArray,
    "exists_any",
  );
  expect_op(
    "?&",
    Some(SqlType::Hstore),
    SqlType::TextArray,
    "exists_all",
  );
  expect_op("-", Some(SqlType::Hstore), SqlType::Text, "delete");
  expect_op("-", Some(SqlType::Hstore), SqlType::TextArray, "delete");
  expect_op("||", Some(SqlType::Hstore), SqlType::Hstore, "hs_concat");
  expect_op("@>", Some(SqlType::Hstore), SqlType::Hstore, "hs_contains");
  expect_op("<@", Some(SqlType::Hstore), SqlType::Hstore, "hs_contained");
  expect_op("%%", None, SqlType::Hstore, "hstore_to_array");
  expect_op("%#", None, SqlType::Hstore, "hstore_to_matrix");
  expect_op("=", Some(SqlType::Hstore), SqlType::Hstore, "hstore_eq");
  expect_op("<>", Some(SqlType::Hstore), SqlType::Hstore, "hstore_ne");
  expect_op("#<#", Some(SqlType::Hstore), SqlType::Hstore, "hstore_lt");
  expect_op("#<=#", Some(SqlType::Hstore), SqlType::Hstore, "hstore_le");
  expect_op("#>#", Some(SqlType::Hstore), SqlType::Hstore, "hstore_gt");
  expect_op("#>=#", Some(SqlType::Hstore), SqlType::Hstore, "hstore_ge");

  // Upstream `delete(hstore, hstore)` keeps its standard name; an untyped
  // literal still resolves to the `delete(hstore, text)` overload first.
  expect_op("-", Some(SqlType::Hstore), SqlType::Hstore, "delete");
  let delete_literal = registry
    .resolve_op("-", Some(SqlType::Hstore), SqlType::Unknown)
    .expect("delete(hstore, text) for an untyped literal");
  assert_eq!(delete_literal.right_ty, SqlType::Text);
  assert_eq!(delete_literal.func_name, "delete");

  let ty = registry.resolve_type("hstore").unwrap();
  assert_eq!(ty.input_func.as_deref(), Some("hstore_in"));
  assert_eq!(ty.output_func.as_deref(), Some("hstore_out"));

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
  let err = def
    .handler
    .call_scalar(&def.meta.name, &[], &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), "42883");
  let err = def
    .handler
    .call_scalar(&def.meta.name, &[text("a=>1").as_datum()], &mut ctx)
    .unwrap_err();
  assert_eq!(err_sqlstate(&err), "42883");
}

#[test]
fn flat_1d_text_array_without_dim_header_constructs_and_slices_hstore() {
  let registry = registry();
  let mut ctx = LocalPluginCallCtx::default();
  let flat = SqlArray::from_text_slice(&["a", "1", "b", "hello"]).expect("1D text array");
  let hstore = registry
    .resolve_func("hstore", 1)
    .unwrap()
    .invoke_scalar(&borrow_args(&[OwnedDatum::Array(flat)]), &mut ctx)
    .expect("hstore(ARRAY[...])");
  let fetched = registry
    .resolve_func("fetchval", 2)
    .unwrap()
    .invoke_scalar(
      &borrow_args(&[hstore.clone(), OwnedDatum::Text("b".into())]),
      &mut ctx,
    )
    .expect("fetchval('b')");
  assert_eq!(fetched, OwnedDatum::Text("hello".into()));

  let slice_keys = SqlArray::from_text_slice(&["b"]).expect("1D slice key array");
  let sliced = registry
    .resolve_func("slice", 2)
    .unwrap()
    .invoke_scalar(
      &borrow_args(&[hstore, OwnedDatum::Array(slice_keys)]),
      &mut ctx,
    )
    .expect("slice(hstore, ARRAY['b'])");
  let slice_fetched = registry
    .resolve_func("fetchval", 2)
    .unwrap()
    .invoke_scalar(
      &borrow_args(&[sliced, OwnedDatum::Text("b".into())]),
      &mut ctx,
    )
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
    .invoke_set(&borrow_args(from_ref(&big)), &mut ctx, &mut buf)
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
    .invoke_set(&borrow_args(from_ref(&small)), &mut ctx, &mut buf)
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
    .invoke_set(&borrow_args(from_ref(&small)), &mut ctx, &mut buf)
    .expect("skeys");
  assert_eq!(
    buf.to_rows(),
    vec![
      vec![OwnedDatum::Text("a".into())],
      vec![OwnedDatum::Text("b".into())],
    ]
  );

  svals_fn
    .invoke_set(&borrow_args(from_ref(&small)), &mut ctx, &mut buf)
    .expect("svals");
  assert_eq!(
    buf.to_rows(),
    vec![vec![OwnedDatum::Text("1".into())], vec![OwnedDatum::Null]]
  );
}
