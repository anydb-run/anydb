//! Integration tests for the built-in `pg_trgm` extension provider.

use core::slice::from_ref;

use anydb_plugin::PgTrgmPlugin;
use anydb_plugin_core::{
  LocalPluginCallCtx, PluginRegistry, array::SqlArrayRef, err_sqlstate,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::PluginResult;
use anydb_spi_type::{OwnedDatum, OwnedDecimal, SqlType};
use anydb_tuple::{DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, encode_decimal};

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
  assert_eq!(SqlArrayRef::from_ref(array.as_view()).unwrap().len(), 4);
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

#[test]
fn set_limit_accepts_wire_numeric_and_rejects_invalid_bounds() {
  fn numeric_datum(text: &str) -> OwnedDatum {
    let mut raw = Vec::new();
    encode_decimal(text.as_bytes(), &mut raw).expect("encode decimal");
    OwnedDatum::Numeric(OwnedDecimal::from(raw))
  }

  let mut registry = registry();
  let func = registry
    .resolve_func("set_limit", 1)
    .expect("set_limit")
    .clone();

  for (text_val, expected_f32, expected_guc) in [
    ("0.3", 0.3_f32, "0.3"),
    ("0.05", 0.05_f32, "0.05"),
    ("0.3000", 0.3_f32, "0.3"),
    ("0.350", 0.35_f32, "0.35"),
    ("0.5", 0.5_f32, "0.5"),
    ("0.0", 0.0_f32, "0.0"),
    ("-0.0", 0.0_f32, "0.0"),
    ("1.0", 1.0_f32, "1.0"),
  ] {
    let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
    let out = func
      .eval_scalar(&[numeric_datum(text_val)], &mut host)
      .unwrap_or_else(|err| panic!("set_limit({text_val}) failed: {err:?}"));
    assert_eq!(out, OwnedDatum::Float4(expected_f32), "{text_val}");
    assert_eq!(registry.get_guc(GUC_SIM), Some(expected_guc), "{text_val}");
  }

  for bad in [
    numeric_datum("1.5"),
    numeric_datum("-0.1"),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![DECIMAL_NAN])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![DECIMAL_INFINITY])),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![DECIMAL_NEG_INFINITY])),
    OwnedDatum::Numeric(OwnedDecimal::from(Vec::new())),
    OwnedDatum::Numeric(OwnedDecimal::from(vec![3])),
  ] {
    let mut host = LocalPluginCallCtx::new(registry.guc_map_mut());
    let err = func
      .eval_scalar(from_ref(&bad), &mut host)
      .expect_err("out-of-range or non-finite numeric must fail");
    assert_eq!(
      err_sqlstate(&err),
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "{bad:?}"
    );
  }
}

fn oracle_trgm_word_similarity(query: &str, document: &str, strict: bool) -> f32 {
  fn extract(text: &str) -> (Vec<[char; 3]>, Vec<u8>) {
    let mut out = Vec::new();
    let mut bound = Vec::new();
    for word in text.split(|c: char| !c.is_alphanumeric()) {
      if word.is_empty() {
        continue;
      }
      let start = out.len();
      let mut prev = ' ';
      let mut cur = ' ';
      for lc in word.chars().flat_map(char::to_lowercase) {
        out.push([prev, cur, lc]);
        prev = cur;
        cur = lc;
      }
      out.push([prev, cur, ' ']);
      bound.resize(out.len(), 0);
      bound[start] |= 0x01;
      bound[out.len() - 1] |= 0x02;
    }
    (out, bound)
  }
  let (mut q, _) = extract(query);
  q.sort_unstable();
  q.dedup();
  if q.is_empty() {
    return 0.0;
  }
  let (doc, bound) = extract(document);
  if doc.is_empty() {
    return 0.0;
  }
  let mut best = 0.0_f32;
  for l in 0..doc.len() {
    if strict && bound[l] & 0x01 == 0 {
      continue;
    }
    for r in l..doc.len() {
      if strict && bound[r] & 0x02 == 0 {
        continue;
      }
      let mut win = doc[l..=r].to_vec();
      win.sort_unstable();
      win.dedup();
      let hit = win.iter().filter(|t| q.binary_search(t).is_ok()).count();
      let union = q.len() + win.len() - hit;
      if union > 0 {
        best = best.max(hit as f32 / union as f32);
      }
    }
  }
  best
}

#[test]
fn word_similarity_matches_brute_force_oracle_and_scales_linearly_on_repeats() {
  let reg = registry();
  let cases = [
    ("", ""),
    ("", "abc"),
    ("abc", ""),
    ("...", "!!! ???"),
    ("a", "a"),
    ("a", "a a a"),
    ("ab", "ab xyz ab xyz ab"),
    ("abc def", "abc x def def def def"),
    ("word", "two words and wording"),
    ("αβγ", "δ ε αβγδ ζ αβγ"),
    ("café", "CAFÉ au lait"),
    ("ab cd ef", "gh ab ij cd ef kl ab"),
  ];
  for (q, d) in cases {
    for (strict, fn_name) in [(false, "word_similarity"), (true, "strict_word_similarity")] {
      let got = as_f32(eval(&reg, fn_name, &[text(q), text(d)]));
      let want = oracle_trgm_word_similarity(q, d, strict);
      assert!(
        (got - want).abs() <= f32::EPSILON,
        "mismatch strict={strict} q={q:?} d={d:?}: got={got}, want={want}"
      );
    }
  }

  // Adversarial repeated-word document that previously triggered O(N^2) rescan.
  let repeat_doc = "a ".repeat(4_000);
  let sim_repeat = as_f32(eval(
    &reg,
    "word_similarity",
    &[text("a"), text(&repeat_doc)],
  ));
  assert!((sim_repeat - 1.0).abs() < 1e-6);
  let strict_repeat = as_f32(eval(
    &reg,
    "strict_word_similarity",
    &[text("a"), text(&repeat_doc)],
  ));
  assert!((strict_repeat - 1.0).abs() < 1e-6);

  // Prefix-retained non-query mismatching gap + repeated tail.
  let tail_doc = format!("abc x {}", "def ".repeat(2_000));
  let sim_tail = as_f32(eval(
    &reg,
    "word_similarity",
    &[text("abc def"), text(&tail_doc)],
  ));
  let want_tail = oracle_trgm_word_similarity("abc def", "abc x def def", false);
  assert!((sim_tail - want_tail).abs() < 1e-6);

  // Adversarial cases with alternating noise + hit blocks checked against brute-force oracle.
  let tricky_cases = [
    ("w0 w1 w2 w3 w4 w5", "w0 w1 w2 w3 w4"),
    ("w0 w1 w2 w3 w4 w5", "zzz w0 w1 w2 w3 w4"),
    ("w0 w1 w2 w3 w4 w5", "w0 w1 zzz w2 w3 w4"),
    ("w0 w1 w2 w3 w4 w5", "w0 zzz w1 w2 yyy w3 w4 zzz"),
    (
      "alpha beta gamma delta",
      "noise1 alpha beta noise2 gamma alpha noise1 beta",
    ),
    ("p1 p2 p3 p4 p5 p6", "p1 p2 n1 p3 p4 n1 p5"),
  ];
  for (q, d) in tricky_cases {
    for (strict, fn_name) in [(false, "word_similarity"), (true, "strict_word_similarity")] {
      let got = as_f32(eval(&reg, fn_name, &[text(q), text(d)]));
      let want = oracle_trgm_word_similarity(q, d, strict);
      assert!(
        (got - want).abs() <= f32::EPSILON,
        "tricky mismatch strict={strict} q={q:?} d={d:?}: got={got}, want={want}"
      );
    }
  }

  // Compare medium-scale (M = 25) subset, leading-noise, and mid-noise documents
  // against the brute-force oracle for both `word_similarity` and `strict_word_similarity`.
  let med_words: Vec<String> = (0..25_usize)
    .map(|i| {
      let b = ((i / 26) % 26) as u8 + b'a';
      let c = (i % 26) as u8 + b'a';
      format!("m{}{}", b as char, c as char)
    })
    .collect();
  let med_q = med_words.join(" ");
  let med_sub = med_words[..med_words.len() - 1].join(" ");
  let med_lead = format!("zzz {med_sub}");
  let med_mid = format!(
    "{} zzz {}",
    med_words[..12].join(" "),
    med_words[12..med_words.len() - 1].join(" ")
  );
  for (tag, doc) in [
    ("med_sub", med_sub.as_str()),
    ("med_lead", med_lead.as_str()),
    ("med_mid", med_mid.as_str()),
  ] {
    for (strict, fn_name) in [(false, "word_similarity"), (true, "strict_word_similarity")] {
      let got = as_f32(eval(&reg, fn_name, &[text(&med_q), text(doc)]));
      let want = oracle_trgm_word_similarity(&med_q, doc, strict);
      assert!(
        (got - want).abs() <= f32::EPSILON,
        "{tag} {fn_name} oracle mismatch: got={got}, want={want}"
      );
    }
  }

  // Unique-subset scaling test (`M = 4_000`) plus leading/middle noise variants.
  let words: Vec<String> = (0..4_000_usize)
    .map(|i| {
      let a = ((i / (26 * 26)) % 26) as u8 + b'a';
      let b = ((i / 26) % 26) as u8 + b'a';
      let c = (i % 26) as u8 + b'a';
      format!("k{}{}{}", a as char, b as char, c as char)
    })
    .collect();
  let big_query = words.join(" ");
  let big_subset = words[..words.len() - 1].join(" ");
  let leading_noise = format!("q0q {big_subset}");
  let mid_noise = format!(
    "{} q0q {}",
    words[..words.len() / 2].join(" "),
    words[words.len() / 2..words.len() - 1].join(" ")
  );

  let q_trgm_cnt = as_array_len(eval(&reg, "show_trgm", &[text(&big_query)]).expect("show_trgm"));
  let sub_trgm_cnt =
    as_array_len(eval(&reg, "show_trgm", &[text(&big_subset)]).expect("show_trgm"));
  let noise_trgm_cnt = as_array_len(eval(&reg, "show_trgm", &[text("q0q")]).expect("show_trgm"));
  let want_subset = sub_trgm_cnt as f32 / q_trgm_cnt as f32;
  let want_mid = sub_trgm_cnt as f32 / (q_trgm_cnt + noise_trgm_cnt) as f32;

  for (tag, doc, expected) in [
    ("big_subset", big_subset.as_str(), want_subset),
    ("leading_noise", leading_noise.as_str(), want_subset),
    ("mid_noise", mid_noise.as_str(), want_mid),
  ] {
    for fn_name in ["word_similarity", "strict_word_similarity"] {
      let got = as_f32(eval(&reg, fn_name, &[text(&big_query), text(doc)]));
      assert!(
        (got - expected).abs() <= f32::EPSILON,
        "{tag} {fn_name} drift: got={got}, expected={expected}"
      );
    }
  }
}

fn as_array_len(v: OwnedDatum) -> usize {
  match v {
    OwnedDatum::Array(arr) => SqlArrayRef::from_bytes(arr.as_bytes())
      .expect("array")
      .len(),
    other => panic!("expected Array, got {other:?}"),
  }
}
