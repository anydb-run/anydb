//! Standalone multilingual segmentation and query tests for `fts_kernel`.

use fts_kernel::{
  MAX_QUERY_BYTES, TsConfig, TsError, TsQuery, TsVector, check_query_bytes, check_query_li_budget,
  eval_tsvector_match, phraseto_tsquery, plainto_tsquery, to_tsquery, to_tsvector, ts_rank,
};

#[test]
fn cjk_and_multilingual_segmentation_preserves_phrase_position() -> Result<(), TsError> {
  let vec = to_tsvector("数据库查询优化引擎", TsConfig::Auto);
  assert!(plainto_tsquery("数据库", TsConfig::Auto)?.matches(&vec));
  assert!(phraseto_tsquery("数据库 查询", TsConfig::Auto)?.matches(&vec));

  let en = to_tsvector("Cutting sharp tools rapidly", TsConfig::English);
  let q = to_tsquery("cut <-> sharp", TsConfig::English)?;
  assert!(q.matches(&en));
  Ok(())
}

#[test]
fn tsvector_binary_roundtrip_and_weight() -> Result<(), TsError> {
  let vec = to_tsvector("cat", TsConfig::Simple)
    .setweight(b'A')?
    .concat(to_tsvector("dog", TsConfig::Simple).setweight(b'B')?);
  let encoded = vec.encode()?;
  let decoded = TsVector::decode(&encoded)?;
  assert_eq!(decoded, vec);

  let q_a = TsQuery::parse("cat:A")?;
  assert!(q_a.matches(&decoded));
  assert!(ts_rank(&q_a, &decoded) > 0.0);
  assert!(eval_tsvector_match(&decoded.to_string(), "cat:A & dog:B")?);
  Ok(())
}

#[test]
fn prefix_recheck_is_only_required_for_a_weighted_prefix() -> Result<(), TsError> {
  assert!(!TsQuery::prefix("cut").needs_recheck());
  let weighted = TsQuery::parse("cut:*A")?;
  assert!(weighted.needs_recheck());
  Ok(())
}

#[test]
fn gin_index_config_covers_only_matching_vector_config() {
  for cfg in [
    TsConfig::Simple,
    TsConfig::Auto,
    TsConfig::English,
    TsConfig::Chinese,
  ] {
    assert!(cfg.covers_vector(cfg));
  }
  assert!(!TsConfig::Simple.covers_vector(TsConfig::Auto));
  assert!(!TsConfig::Auto.covers_vector(TsConfig::Simple));
  assert!(!TsConfig::English.covers_vector(TsConfig::German));
}

#[test]
fn public_or_li_and_budget_helpers_enforce_flat_or_and_limits() -> Result<(), TsError> {
  let item_li: Vec<TsQuery> = (0..2_000)
    .map(|i| TsQuery::lexeme(&format!("k{i}")))
    .collect();
  let flat = TsQuery::or_li(item_li);
  assert!(matches!(flat, TsQuery::Or(ref v) if v.len() == 2_000));
  flat.check_budget()?;

  let over_li: Vec<TsQuery> = (0..2_050)
    .map(|i| TsQuery::lexeme(&format!("k{i}")))
    .collect();
  assert!(matches!(
    check_query_li_budget(over_li.iter()),
    Err(TsError::Syntax(_))
  ));

  let oversized = "a".repeat(MAX_QUERY_BYTES + 1);
  assert!(matches!(
    check_query_bytes(&oversized),
    Err(TsError::Syntax(_))
  ));
  Ok(())
}
