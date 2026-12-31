//! Integration tests for `hstore` operator-backed behavior: lookups, deletion,
//! slices, containment, concatenation and the btree ordering family.
//!
//! Expected outputs mirror `contrib/hstore/expected/hstore.out`.

use core::slice::from_ref;

use anydb_plugin::HstorePlugin;
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginRegistry, SqlArray, SqlArrayBuilder, SqlArrayRef,
};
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

/// Declared type a datum binds as; arrays report their element family.
fn datum_ty(datum: &OwnedDatum) -> SqlType {
  if let OwnedDatum::Array(array) = datum {
    let view = SqlArrayRef::from_ref(array.as_view()).expect("well-formed array");
    return view.elem_type().array_of();
  }
  datum.sql_type().expect("typed argument")
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> OwnedDatum {
  let mut ctx = LocalPluginCallCtx::default();
  let ty_li: Vec<SqlType> = arg_li.iter().map(datum_ty).collect();
  registry
    .resolve_func_typed(name, &ty_li)
    .unwrap_or_else(|| panic!("{name} overload for {ty_li:?}"))
    .invoke_scalar(&borrow_args(arg_li), &mut ctx)
    .unwrap_or_else(|err| panic!("{name}({arg_li:?}) failed: {err}"))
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

/// Packs `text[]` preserving `NULL` elements.
fn text_array(value_li: &[Option<&str>]) -> OwnedDatum {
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

fn matrix(raw: &[u8]) -> OwnedDatum {
  OwnedDatum::Array(SqlArray::parse_pg_text(SqlType::Text, raw).unwrap())
}

#[test]
fn fetchval_exist_defined_and_legacy_aliases() {
  let registry = registry();
  let hs = text(r#"aa=>NULL, bb=>"NULL""#);
  let fetch = |name: &str, key: &str| {
    let out = eval(&registry, name, &[hs.clone(), text(key)]);
    match out {
      OwnedDatum::Null => None,
      OwnedDatum::Text(value) => Some(value.to_string()),
      OwnedDatum::Bool(flag) => Some(flag.to_string()),
      _ => panic!("unexpected datum"),
    }
  };
  assert_eq!(fetch("fetchval", "aa"), None);
  assert_eq!(fetch("fetchval", "bb"), Some("NULL".into()));
  assert_eq!(fetch("fetchval", "cc"), None);
  assert_eq!(fetch("exist", "aa"), Some("true".into()));
  assert_eq!(fetch("isexists", "aa"), Some("true".into()));
  assert_eq!(fetch("exist", "cc"), Some("false".into()));
  assert_eq!(fetch("defined", "aa"), Some("false".into()));
  assert_eq!(fetch("isdefined", "bb"), Some("true".into()));
  assert_eq!(fetch("defined", "cc"), Some("false".into()));
}

#[test]
fn exists_any_and_all_skip_null_elements() {
  let registry = registry();
  let hs = text(r#"a=>1, b=>2"#);
  let eval_bool = |key_li: &[Option<&str>], func: &str| {
    let out = eval(&registry, func, &[hs.clone(), text_array(key_li)]);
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
fn delete_by_text_matches_upstream() {
  let registry = registry();
  let delete =
    |hs: &str, key: &str| text_of(&eval(&registry, "delete", &[text(hs), text(key)])).to_owned();
  assert_eq!(delete(r#"a=>1 , b=>2, c=>3"#, "a"), r#""b"=>"2", "c"=>"3""#);
  assert_eq!(
    delete(r#"a=>null , b=>2, c=>3"#, "a"),
    r#""b"=>"2", "c"=>"3""#
  );
  assert_eq!(
    delete(r#"a=>1 , b=>2, c=>3"#, "d"),
    r#""a"=>"1", "b"=>"2", "c"=>"3""#
  );
  assert_eq!(delete(r#"a=>1, b=>2, c=>3"#, "b"), r#""a"=>"1", "c"=>"3""#);
}

#[test]
fn delete_by_array_matches_upstream() {
  let registry = registry();
  let delete = |hs: &str, key_li: OwnedDatum| {
    text_of(&eval(&registry, "delete", &[text(hs), key_li])).to_owned()
  };
  assert_eq!(
    delete(r#"a=>1 , b=>2, c=>3"#, text_array(&[Some("d"), Some("e")])),
    r#""a"=>"1", "b"=>"2", "c"=>"3""#
  );
  assert_eq!(
    delete(r#"a=>1 , b=>2, c=>3"#, text_array(&[Some("d"), Some("b")])),
    r#""a"=>"1", "c"=>"3""#
  );
  assert_eq!(
    delete(r#"a=>1 , b=>2, c=>3"#, text_array(&[Some("a"), Some("c")])),
    r#""b"=>"2""#
  );
  // A 2-D key list flattens the same way upstream.
  assert_eq!(delete(r#"a=>1 , b=>2, c=>3"#, matrix(b"{{b},{c},{a}}")), "");
  assert_eq!(
    delete(r#"a=>1 , b=>2, c=>3"#, text_array(&[])),
    r#""a"=>"1", "b"=>"2", "c"=>"3""#
  );
}

#[test]
fn delete_by_hstore_keeps_value_mismatches() {
  let registry = registry();
  let def = registry
    .resolve_func_typed("delete", &[SqlType::Hstore, SqlType::Hstore])
    .expect("delete(hstore, hstore)");
  let mut ctx = LocalPluginCallCtx::default();
  let mut delete = |hs: &str, other: &str| {
    let arg_li = [text(hs), text(other)];
    let out = def
      .invoke_scalar(&borrow_args(&arg_li), &mut ctx)
      .unwrap_or_else(|err| panic!("delete({hs:?}, {other:?}) failed: {err}"));
    text_of(&out).to_owned()
  };
  assert_eq!(
    delete(r#"b=>2, c=>3, aa=>1"#, r#"b=>2, aa=>4"#),
    r#""c"=>"3", "aa"=>"1""#
  );
  assert_eq!(
    delete(r#"b=>2, c=>3, aa=>1"#, r#"c=>3, aa=>NULL"#),
    r#""b"=>"2", "aa"=>"1""#
  );
  assert_eq!(delete(r#"b=>2, c=>3, aa=>1"#, r#"b=>2, c=>3, aa=>1"#), "");
  assert_eq!(
    delete(r#"b=>2, c=>3, aa=>1"#, r#"b=>2"#),
    r#""c"=>"3", "aa"=>"1""#
  );
  assert_eq!(
    delete(r#"b=>2, c=>3, aa=>1"#, ""),
    r#""b"=>"2", "c"=>"3", "aa"=>"1""#
  );
}

#[test]
fn slice_matches_upstream_outputs() {
  let registry = registry();
  let slice = |hs: &str, key_li: OwnedDatum| {
    text_of(&eval(&registry, "slice", &[text(hs), key_li])).to_owned()
  };
  assert_eq!(
    slice(
      r#"b=>2, c=>3, aa=>1"#,
      text_array(&[Some("g"), Some("h"), Some("i")])
    ),
    ""
  );
  assert_eq!(
    slice(r#"b=>2, c=>3, aa=>1"#, text_array(&[Some("c"), Some("b")])),
    r#""b"=>"2", "c"=>"3""#
  );
  assert_eq!(
    slice(r#"b=>2, c=>3, aa=>1"#, text_array(&[Some("aa"), Some("b")])),
    r#""b"=>"2", "aa"=>"1""#
  );
  assert_eq!(
    slice(
      r#"b=>2, c=>3, aa=>1"#,
      text_array(&[Some("c"), Some("b"), Some("aa")])
    ),
    r#""b"=>"2", "c"=>"3", "aa"=>"1""#
  );
  // `NULL` keys in the key list are ignored.
  assert_eq!(
    slice(
      r#"a=>1, b=>2"#,
      text_array(&[None, Some("a"), Some("missing")])
    ),
    r#""a"=>"1""#
  );
}

#[test]
fn slice_array_preserves_shape_and_nulls() {
  let registry = registry();
  let slice = |hs: &str, key_li: OwnedDatum| {
    let out = eval(&registry, "slice_array", &[text(hs), key_li]);
    let OwnedDatum::Array(out) = out else {
      panic!("expected text array");
    };
    out
  };
  let out = slice(
    r#"b=>16, c=>d , aa=>"NULL""#,
    text_array(&[Some("aa"), Some("c")]),
  );
  let view = SqlArrayRef::from_ref(out.as_view()).unwrap();
  assert_eq!(view.ndim(), 1);
  assert_eq!(view.get_str(0), Some("NULL"));
  assert_eq!(view.get_str(1), Some("d"));

  let out = slice(
    r#"b=>16, c=>d , aa=>NULL"#,
    text_array(&[Some("aa"), Some("c")]),
  );
  let view = SqlArrayRef::from_ref(out.as_view()).unwrap();
  assert!(view.is_null(0));
  assert_eq!(view.get_str(1), Some("d"));

  // A 2-D key list maps to a 2-D result matrix.
  let out = slice(r#"b=>2, c=>3, d=>4, aa=>1"#, matrix(b"{{b,d},{aa,c}}"));
  let view = SqlArrayRef::from_ref(out.as_view()).unwrap();
  assert_eq!(view.ndim(), 2);
  assert_eq!(view.dim_len(0), Some(2));
  assert_eq!(view.dim_len(1), Some(2));
  assert_eq!(view.get_str(0), Some("2"));
  assert_eq!(view.get_str(1), Some("4"));
  assert_eq!(view.get_str(2), Some("1"));
  assert_eq!(view.get_str(3), Some("3"));

  // Missing keys and NULL values yield NULL cells.
  let out = slice(r#"aa=>NULL"#, text_array(&[Some("aa"), Some("c"), None]));
  let view = SqlArrayRef::from_ref(out.as_view()).unwrap();
  assert!(view.is_null(0));
  assert!(view.is_null(1));
}

#[test]
fn contains_and_contained_match_upstream() {
  let registry = registry();
  let contains =
    |left: &str, right: &str| eval(&registry, "hs_contains", &[text(left), text(right)]);
  assert_eq!(
    contains(r#"a=>b, b=>1, c=>NULL"#, r#"a=>b"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    contains(r#"a=>b, b=>1, c=>NULL"#, r#"a=>b, c=>NULL"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    contains(r#"a=>b, b=>1, c=>NULL"#, r#"a=>b, g=>NULL"#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    contains(r#"a=>b, b=>1, c=>NULL"#, r#"g=>NULL"#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    contains(r#"a=>b, b=>1, c=>NULL"#, r#"a=>c"#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(contains(r#"a=>NULL"#, r#"a=>"""#), OwnedDatum::Bool(false));
  let contained =
    |left: &str, right: &str| eval(&registry, "hs_contained", &[text(left), text(right)]);
  assert_eq!(
    contained(r#"a=>1"#, r#"a=>1, b=>2"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    contained(r#"a=>1, b=>2"#, r#"a=>1"#),
    OwnedDatum::Bool(false)
  );
}

#[test]
fn concat_right_operand_wins_and_sides_may_be_empty() {
  let registry = registry();
  let concat = |left: &str, right: &str| {
    text_of(&eval(&registry, "hs_concat", &[text(left), text(right)])).to_owned()
  };
  assert_eq!(
    concat(r#"b=>2, aa=>1, cq=>3"#, r#"b=>g, cq=>l, fg=>f"#),
    r#""b"=>"g", "aa"=>"1", "cq"=>"l", "fg"=>"f""#
  );
  assert_eq!(
    concat(r#"b=>2, aa=>1, cq=>3"#, r#"aq=>l"#),
    r#""b"=>"2", "aa"=>"1", "aq"=>"l", "cq"=>"3""#
  );
  assert_eq!(
    concat(r#"b=>2, aa=>1, cq=>3"#, r#"aa=>l"#),
    r#""b"=>"2", "aa"=>"l", "cq"=>"3""#
  );
  assert_eq!(
    concat(r#"b=>2, aa=>1, cq=>3"#, ""),
    r#""b"=>"2", "aa"=>"1", "cq"=>"3""#
  );
  assert_eq!(
    concat("", r#"b=>g, cq=>l, fg=>f"#),
    r#""b"=>"g", "cq"=>"l", "fg"=>"f""#
  );
  assert_eq!(concat("", ""), "");
}

#[test]
fn btree_ordering_matches_hstore_cmp() {
  let registry = registry();
  let cmp =
    |left: &str, right: &str| match eval(&registry, "hstore_cmp", &[text(left), text(right)]) {
      OwnedDatum::Int4(value) => value,
      _ => panic!("expected int4 datum"),
    };
  let boolean =
    |name: &str, left: &str, right: &str| eval(&registry, name, &[text(left), text(right)]);
  // Empty operands: the nonempty side is larger.
  assert_eq!(cmp("", ""), 0);
  assert_eq!(cmp("", r#"a=>1"#), -1);
  assert_eq!(cmp(r#"a=>1"#, ""), 1);
  // Concatenated pair bytes compare first.
  assert_eq!(cmp(r#"a=>1"#, r#"b=>2"#), -1);
  assert_eq!(cmp(r#"b=>2"#, r#"a=>1"#), 1);
  assert_eq!(cmp(r#"a=>1"#, r#"a=>1"#), 0);
  // Equal byte streams with different key/value splits fall through to the
  // entry layout: the shorter first key sorts earlier here.
  assert_eq!(cmp(r#"ab=>c"#, r#"a=>bc"#), 1);
  // Equal end positions with a NULL value flag sort larger.
  assert_eq!(cmp(r#"a=>NULL"#, r#"a=>"""#), 1);
  assert_eq!(cmp(r#"a=>"""#, r#"a=>NULL"#), -1);
  // More pairs break ties after equal byte length.
  assert_eq!(cmp(r#"ab=>c"#, r#"a=>b, c=>"""#), -1);

  assert_eq!(
    boolean("hstore_eq", r#"a=>1, b=>2"#, r#"a=>1, b=>2"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    boolean("hstore_eq", r#"a=>1"#, r#"a=>2"#),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    boolean("hstore_ne", r#"a=>1"#, r#"a=>2"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    boolean("hstore_lt", r#"a=>1"#, r#"b=>2"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    boolean("hstore_le", r#"a=>1"#, r#"a=>1"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    boolean("hstore_gt", r#"b=>2"#, r#"a=>1"#),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    boolean("hstore_ge", r#"b=>2"#, r#"b=>2"#),
    OwnedDatum::Bool(true)
  );
}

#[test]
fn empty_operands_stream_null_for_free() {
  let registry = registry();
  // fetchval on an empty hstore is NULL without parsing errors.
  let out = eval(&registry, "fetchval", &[text(""), text("a")]);
  assert_eq!(out, OwnedDatum::Null);
  let out = eval(&registry, "exist", &[text(""), text("a")]);
  assert_eq!(out, OwnedDatum::Bool(false));
  let out = eval(&registry, "defined", &[text(""), text("a")]);
  assert_eq!(out, OwnedDatum::Bool(false));
}

#[test]
fn duplicate_keys_use_last_value_and_match_json() {
  let registry = registry();
  // Stored values pass through `hstore_in`, which keeps the last duplicate.
  let hs = eval(&registry, "hstore_in", &[text("a=>1, a=>2")]);
  assert_eq!(
    eval(&registry, "fetchval", &[hs.clone(), text("a")]),
    text("2")
  );
  assert_eq!(
    eval(&registry, "defined", &[hs.clone(), text("a")]),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "exist", &[hs.clone(), text("a")]),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "hstore_to_json", from_ref(&hs)),
    text(r#"{"a": "2"}"#)
  );

  let null_last = eval(&registry, "hstore_in", &[text("a=>1, a=>NULL")]);
  assert_eq!(
    eval(&registry, "fetchval", &[null_last.clone(), text("a")]),
    OwnedDatum::Null
  );
  assert_eq!(
    eval(&registry, "defined", &[null_last.clone(), text("a")]),
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval(&registry, "exist", &[null_last.clone(), text("a")]),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "hstore_to_json", &[null_last]),
    text(r#"{"a": null}"#)
  );
}

#[test]
fn read_ops_scan_canonical_ordered_text() {
  let registry = registry();
  let hs = eval(
    &registry,
    "hstore_in",
    &[text(r#""z\"z"=>"v1", "long"=>"v2", ""=>"v0""#)],
  );
  assert_eq!(text_of(&hs), r#"""=>"v0", "z\"z"=>"v1", "long"=>"v2""#);
  let escaped = text("z\"z");
  assert_eq!(
    eval(&registry, "fetchval", &[hs.clone(), escaped.clone()]),
    text("v1")
  );
  assert_eq!(
    eval(&registry, "exist", &[hs.clone(), escaped.clone()]),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "defined", &[hs.clone(), text("")]),
    OwnedDatum::Bool(true)
  );
  assert_eq!(
    eval(&registry, "fetchval", &[hs.clone(), text("zzzzz")]),
    OwnedDatum::Null
  );
  assert_eq!(
    eval(
      &registry,
      "exists_all",
      &[hs, text_array(&[Some(""), Some("z\"z"), Some("long")])]
    ),
    OwnedDatum::Bool(true)
  );
}
