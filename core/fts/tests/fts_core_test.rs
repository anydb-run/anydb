//! Standalone multilingual segmentation and query tests for `anydb_fts_core`.

use anydb_fts_core::{
  TsConfig, TsQuery, TsVector, eval_tsvector_match, phraseto_tsquery, plainto_tsquery, to_tsquery,
  to_tsvector, ts_rank,
};

const ERROR_VECTOR: &str = "valid tsvector";
const ERROR_QUERY: &str = "valid query";
const ERROR_WEIGHTED: &str = "valid weighted query";
const ERROR_MATCH: &str = "match";

#[test]
fn cjk_and_multilingual_segmentation_preserves_phrase_position() {
  let vec = to_tsvector("数据库查询优化引擎", TsConfig::Auto);
  assert!(
    plainto_tsquery("数据库", TsConfig::Auto)
      .unwrap()
      .matches(&vec)
  );
  assert!(
    phraseto_tsquery("数据库 查询", TsConfig::Auto)
      .unwrap()
      .matches(&vec)
  );

  let en = to_tsvector("Cutting sharp tools rapidly", TsConfig::English);
  let q = to_tsquery("cut <-> sharp", TsConfig::English).expect(ERROR_QUERY);
  assert!(q.matches(&en));
}

#[test]
fn tsvector_binary_roundtrip_and_weight() {
  let vec = to_tsvector("cat", TsConfig::Simple)
    .setweight(b'A')
    .unwrap()
    .concat(
      to_tsvector("dog", TsConfig::Simple)
        .setweight(b'B')
        .unwrap(),
    );
  let encoded = vec.encode().expect(ERROR_VECTOR);
  let decoded = TsVector::decode(&encoded).expect(ERROR_VECTOR);
  assert_eq!(decoded, vec);

  let q_a = TsQuery::parse("cat:A").expect(ERROR_WEIGHTED);
  assert!(q_a.matches(&decoded));
  assert!(ts_rank(&q_a, &decoded) > 0.0);
  assert!(eval_tsvector_match(&decoded.to_string(), "cat:A & dog:B").expect(ERROR_MATCH));
}

#[test]
fn prefix_recheck_is_only_required_for_a_weighted_prefix() {
  assert!(!TsQuery::prefix("cut").needs_recheck());
  let weighted = TsQuery::parse("cut:*A").expect(ERROR_WEIGHTED);
  assert!(weighted.needs_recheck());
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
