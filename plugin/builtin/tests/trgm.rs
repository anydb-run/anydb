//! Integration tests for the built-in `pg_trgm` extension provider.

use anydb_plugin_core::{
  LocalPluginCallCtx,
  PluginRegistry,
  array::SqlArrayRef,
  err_sqlstate,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{OwnedDatum, SqlType};

use anydb_plugin::PgTrgmPlugin;

const GUC_SIM: &str = "pg_trgm.similarity_threshold";
const GUC_WORD: &str = "pg_trgm.word_similarity_threshold";
const GUC_STRICT: &str = "pg_trgm.strict_word_similarity_threshold";

fn registry() -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgTrgmPlugin);
  registry
    .install_builtin("pg_trgm", None, None, false, false)
    .expect("install pg_trgm");
  registry
}

fn eval(registry: &PluginRegistry, name: &str, arg_li: &[OwnedDatum]) -> PluginResult<OwnedDatum> {
  let mut host = LocalPluginCallCtx::default();
  registry
    .resolve_func(name, arg_li.len())
    .expect("registered function")
    .eval_scalar(arg_li, &mut host)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn as_f32(result: PluginResult<OwnedDatum>) -> f32 {
  match result.expect("evaluate function") {
    OwnedDatum::Float4(value) => value,
    other => panic!("expected float4, got {other:?}"),
  }
}

fn as_bool(result: PluginResult<OwnedDatum>) -> bool {
  match result.expect("evaluate function") {
    OwnedDatum::Bool(value) => value,
    other => panic!("expected bool, got {other:?}"),
  }
}

#[test]
fn similarity_and_show_limit() {
  let registry = registry();
  let similarity = as_f32(eval(
    &registry,
    "similarity",
    &[text("word"), text("two words")],
  ));
  assert!(
    similarity > 0.3 && similarity < 0.5,
    "unexpected similarity {similarity}"
  );

  // PostgreSQL uses count / (len1 + len2 - count): 4 / (5 + 10 - 4).
  assert!((similarity - 4.0 / 11.0).abs() < 1e-6);

  let limit = as_f32(eval(&registry, "show_limit", &[]));
  assert!((limit - 0.3).abs() < 1e-6);
}

#[test]
fn show_trgm_returns_text_array() {
  let registry = registry();
  let func = registry.resolve_func("show_trgm", 1).expect("show_trgm");
  assert_eq!(func.ret_ty, SqlType::TextArray);

  let datum = eval(&registry, "show_trgm", &[text("abc")]).expect("show_trgm");
  let OwnedDatum::Array(array) = datum else {
    panic!("expected text[]");
  };
  assert_eq!(
    SqlArrayRef::from_ref(array.as_view()).unwrap().len(),
    4
  );
}

#[test]
fn word_similarity_matches_postgres() {
  let registry = registry();

  let prefix = as_f32(eval(
    &registry,
    "word_similarity",
    &[text("word"), text("two words")],
  ));
  assert!((prefix - 0.8).abs() < 1e-6, "prefix score {prefix}");

  let extended = as_f32(eval(
    &registry,
    "word_similarity",
    &[text("Kabankala"), text("Kabankalan City Public Plaza")],
  ));
  assert!((extended - 0.9).abs() < 1e-6, "extended score {extended}");
}

#[test]
fn strict_word_similarity_spans_multi_word() {
  let registry = registry();

  let multi = as_f32(eval(
    &registry,
    "strict_word_similarity",
    &[text("foo bar"), text("hello foo bar world")],
  ));
  assert!((multi - 1.0).abs() < 1e-6, "multi-word score {multi}");

  // PostgreSQL expected output: distance 0.25 for this pair, so similarity 0.75.
  let official = as_f32(eval(
    &registry,
    "strict_word_similarity",
    &[
      text("Alaikallupoddakulam"),
      text("Alaikallupodda Alankulam"),
    ],
  ));
  assert!((official - 0.75).abs() < 1e-6, "official score {official}");
}

#[test]
fn distance_kernel_and_commutator() {
  let registry = registry();

  let direct = as_f32(eval(
    &registry,
    "word_similarity_dist_op",
    &[text("word"), text("two words")],
  ));
  assert!((direct - 0.2).abs() < 1e-6, "direct distance {direct}");

  let swapped = as_f32(eval(
    &registry,
    "word_similarity_dist_commutator_op",
    &[text("word"), text("two words")],
  ));
  assert!((swapped - 0.6).abs() < 1e-6, "swapped distance {swapped}");

  let strict_distance = as_f32(eval(
    &registry,
    "strict_word_similarity_dist_op",
    &[text("foo bar"), text("hello foo bar world")],
  ));
  assert!((strict_distance - 0.0).abs() < 1e-6);

  let similarity_distance = as_f32(eval(
    &registry,
    "similarity_dist",
    &[text("word"), text("two words")],
  ));
  assert!((similarity_distance - (1.0 - 4.0 / 11.0)).abs() < 1e-6);
}

#[test]
fn operator_manifest_matches_pg_trgm_1_6() {
  let registry = registry();
  let expected_li = [
    ("%", "similarity_op"),
    ("<%", "word_similarity_op"),
    ("%>", "word_similarity_commutator_op"),
    ("<<%", "strict_word_similarity_op"),
    ("%>>", "strict_word_similarity_commutator_op"),
    ("<->", "similarity_dist"),
    ("<<->", "word_similarity_dist_op"),
    ("<->>", "word_similarity_dist_commutator_op"),
    ("<<<->", "strict_word_similarity_dist_op"),
    ("<->>>", "strict_word_similarity_dist_commutator_op"),
  ];
  for (symbol, func_name) in expected_li {
    let op = registry
      .resolve_op(symbol, Some(SqlType::Text), SqlType::Text)
      .unwrap_or_else(|| panic!("operator {symbol} is not bound"));
    assert_eq!(op.func_name, func_name, "operator {symbol}");
    assert!(
      registry.resolve_func(&op.func_name, 2).is_some(),
      "operator {symbol} targets a missing function"
    );
  }
}

#[test]
fn strict_operator_threshold_is_registered() {
  let registry = registry();
  assert_eq!(registry.get_guc(GUC_STRICT), Some("0.5"));
  assert_eq!(registry.get_guc(GUC_WORD), Some("0.6"));

  // 'foo bar' <<% 'hello foo bar world' with the default 0.5 threshold.
  let matched = as_bool(eval(
    &registry,
    "strict_word_similarity_op",
    &[text("foo bar"), text("hello foo bar world")],
  ));
  assert!(matched);

  let swapped = as_bool(eval(
    &registry,
    "strict_word_similarity_commutator_op",
    &[text("foo bar"), text("hello foo bar world")],
  ));
  assert!(!swapped);
}

#[test]
fn wrong_arity_is_rejected() {
  let registry = registry();
  assert!(registry.resolve_func("similarity", 1).is_none());
  assert!(registry.resolve_func("show_trgm", 2).is_none());

  let func = registry
    .resolve_func("similarity", 2)
    .expect("similarity")
    .clone();
  let mut host = LocalPluginCallCtx::default();
  let error = func
    .eval_scalar(&[text("only one")], &mut host)
    .expect_err("arity mismatch must fail");
  assert_eq!(err_sqlstate(&error), "42883");
}

#[test]
fn threshold_guc_validation_rejects_invalid_values() {
  let mut registry = registry();
  let operator = registry
    .resolve_func("similarity_op", 2)
    .expect("similarity_op")
    .clone();
  let arg_li = [text("word"), text("two words")];

  for invalid in ["NaN", "-1", "2.5", "not-a-number"] {
    registry.set_guc(GUC_SIM, invalid);
    let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
    let Err(err) = operator.eval_scalar(&arg_li, &mut host) else {
      panic!("invalid threshold {invalid} was silently accepted");
    };
    assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);
  }

  registry.set_guc(GUC_SIM, "0.9");
  let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
  let matched = operator.eval_scalar(&arg_li, &mut host).expect("evaluate");
  assert_eq!(matched, OwnedDatum::Bool(false));
}

#[test]
fn set_limit_normalizes_negative_zero_and_validates_range() {
  let mut registry = registry();
  let func = registry
    .resolve_func("set_limit", 1)
    .expect("set_limit")
    .clone();
  let operator = registry
    .resolve_func("similarity_op", 2)
    .expect("similarity_op")
    .clone();

  {
    let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
    let result = func
      .eval_scalar(&[OwnedDatum::Float4(-0.0)], &mut host)
      .expect("set_limit");
    assert_eq!(result, OwnedDatum::Float4(0.0));
  }
  assert_eq!(registry.get_guc(GUC_SIM), Some("0.0"));

  // Original assertion: the % operator honours the value written by set_limit.
  {
    let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
    func
      .eval_scalar(&[OwnedDatum::Float4(0.95)], &mut host)
      .expect("set_limit");
    let matched = operator
      .eval_scalar(&[text("word"), text("two words")], &mut host)
      .expect("similarity_op");
    assert_eq!(matched, OwnedDatum::Bool(false));
  }

  let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
  let error = func
    .eval_scalar(&[OwnedDatum::Float8(1.5)], &mut host)
    .expect_err("out-of-range threshold");
  assert_eq!(err_sqlstate(&error), "22023");
}
