use fts_kernel::{
  TsConfig, TsError, TsQuery, TsVector, eval_tsvector_match, phraseto_tsquery, plainto_tsquery,
  to_tsquery, to_tsvector, ts_rank, ts_rank_cd, websearch_to_tsquery,
};

fn main() -> Result<(), TsError> {
  // Multilingual segmentation preserves phrase positions across CJK and English.
  let cjk_vec = to_tsvector("数据库查询优化引擎", TsConfig::Auto);
  let cjk_phrase = phraseto_tsquery("数据库 查询", TsConfig::Auto)?;
  assert!(cjk_phrase.matches(&cjk_vec));

  // English stemming and stop-word gap preservation.
  let en_vec = to_tsvector("Cutting sharp tools rapidly", TsConfig::English);
  let en_query = to_tsquery("cut <-> sharp", TsConfig::English)?;
  assert!(en_query.matches(&en_vec));

  // Plain and Google-style websearch query builders.
  let plain = plainto_tsquery("sharp tools", TsConfig::English)?;
  assert!(plain.matches(&en_vec));
  let web = websearch_to_tsquery("\"sharp tools\" OR engine -missing", TsConfig::English)?;
  assert!(web.matches(&en_vec));

  // Weighted vectors, binary round-trip, and relevance ranking.
  let weighted = to_tsvector("cat", TsConfig::Simple)
    .setweight(b'A')?
    .concat(to_tsvector("dog", TsConfig::Simple).setweight(b'B')?);
  let encoded = weighted.encode()?;
  let decoded = TsVector::decode(&encoded)?;
  assert_eq!(decoded, weighted);

  let q = TsQuery::parse("cat:A & dog:B")?;
  assert!(eval_tsvector_match(&decoded.to_string(), "cat:A & dog:B")?);
  println!(
    "vector={} rank={:.3} rank_cd={:.3}",
    decoded,
    ts_rank(&q, &decoded),
    ts_rank_cd(&q, &decoded),
  );
  Ok(())
}
