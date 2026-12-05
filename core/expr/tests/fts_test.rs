//! Multilingual full-text search kernel and scalar built-in evaluation tests.

use core::{error::Error, result};

use anydb_base::{Datum, OwnedDatum};
use anydb_expr::{EvalCtx, ExprId, ExprIr, ExprNode, FuncId, Result, eval_row};
use anydb_fts_core::{
  TsConfig, TsQuery, TsVector, eval_tsvector_match, phraseto_tsquery, plainto_tsquery, to_tsquery,
  to_tsvector, ts_rank, ts_rank_cd, websearch_to_tsquery,
};

type TestResult = result::Result<(), Box<dyn Error>>;

/// Evaluates a built-in FTS function over text columns.
fn eval_text_fn(id: FuncId, text_li: &[&str]) -> Result<OwnedDatum> {
  let col_li: Vec<Datum<'_>> = text_li.iter().map(|s| Datum::Text(s)).collect();
  let ctx = EvalCtx::new(&col_li, &[]);
  let mut node_li = Vec::with_capacity(text_li.len() + 1);
  let mut arg_li = Vec::with_capacity(text_li.len());
  for idx in 0..text_li.len() {
    node_li.push(ExprNode::Column(idx as u32));
    arg_li.push(ExprId(idx as u32));
  }
  node_li.push(ExprNode::FuncCall {
    id,
    arg_li: 0..text_li.len() as u32,
  });
  let ir = ExprIr::new(&node_li, &arg_li);
  Ok(eval_row(&ir, ExprId(text_li.len() as u32), &ctx)?.into_owned())
}

fn text_datum(datum: OwnedDatum) -> String {
  match datum {
    OwnedDatum::Text(s) => s.to_string(),
    other => panic!("expected text datum, got {other:?}"),
  }
}

#[test]
fn multilingual_morphology_and_exact_surface_rank() -> TestResult {
  // English multi-form indexing & exact-surface ranking.
  let cuting_vec = to_tsvector("Cuting fast tools", TsConfig::Auto);
  let cutting_vec = to_tsvector("Cutting fast tools", TsConfig::Auto);
  let cut_vec = to_tsvector("cut fast tools", TsConfig::Auto);

  let q_cut = to_tsquery("cut", TsConfig::Auto)?;
  let q_cuting = to_tsquery("Cuting", TsConfig::Auto)?;
  assert!(q_cut.matches(&cuting_vec));
  assert!(q_cut.matches(&cutting_vec));
  assert!(q_cuting.matches(&cut_vec));
  assert!(
    to_tsquery("study", TsConfig::English)?
      .matches(&to_tsvector("Studies show", TsConfig::English))
  );

  // Apostrophe lexeme Display -> parse round-trip (cat's).
  let apos_vec = to_tsvector("The cat's toys", TsConfig::English);
  let apos_query = to_tsquery("cat's", TsConfig::English)?;
  let round_trip = TsQuery::parse(&apos_query.to_string())?;
  assert!(round_trip.matches(&apos_vec));
  assert!(to_tsquery("cat", TsConfig::English)?.matches(&apos_vec));

  // Exact surface match outranks stem-only match when query carries expanded variants.
  let q_cutting = to_tsquery("cutting", TsConfig::Auto)?;
  let exact_score = ts_rank(&q_cutting, &cutting_vec);
  let stem_score = ts_rank(&q_cutting, &cut_vec);
  assert!(
    exact_score > stem_score,
    "expected exact surface score {exact_score} > stem-only score {stem_score}"
  );

  // Stopword distance `<2>` preserved, and Simple keeps raw surface tokens without stemming.
  let phrase_vec = to_tsvector("quick the fox", TsConfig::English);
  assert!(to_tsquery("quick <2> fox", TsConfig::English)?.matches(&phrase_vec));
  let simple_vec = text_datum(eval_text_fn(
    FuncId::ToTsvector,
    &["simple", "Cutting tools"],
  )?);
  let simple_q = text_datum(eval_text_fn(FuncId::ToTsquery, &["simple", "cut"])?);
  assert_eq!(
    eval_text_fn(FuncId::TsvectorMatch, &[&simple_vec, &simple_q])?,
    OwnedDatum::Bool(false)
  );
  Ok(())
}

#[test]
fn multilingual_script_and_compound() -> TestResult {
  // Traditional <-> Simplified Chinese + CJK Search position alignment & plainto compound preservation.
  let tc_vec = to_tsvector("數據庫系統查詢優化", TsConfig::Auto);
  let plain_zh = plainto_tsquery("数据库", TsConfig::Auto);
  assert_eq!(plain_zh.to_string(), "'数据库'");
  assert!(plain_zh.matches(&tc_vec));
  assert!(plainto_tsquery("数据库查询", TsConfig::Auto).matches(&tc_vec));
  assert!(eval_tsvector_match("數據庫系統", &plain_zh.to_string())?);
  let cjk_phrase = to_tsvector("中华人民共和国宪法", TsConfig::Auto);
  assert!(phraseto_tsquery("中华人民共和国 宪法", TsConfig::Auto).matches(&cjk_phrase));

  // The engine-neutral parser rejects a schema qualifier; the PG SQL caller
  // strips `pg_catalog.` before lookup.
  assert_eq!(TsConfig::from_name("PG_CATALOG.ENGLISH"), None);
  assert_eq!(TsConfig::from_name("数据库查询配置"), None);
  let Err(error) = eval_text_fn(FuncId::ToTsquery, &["pg_catalog.english", "cats"]) else {
    panic!("a schema-qualified configuration must be resolved by the SQL caller");
  };
  assert!(
    error
      .to_string()
      .contains("unknown text search configuration")
  );

  // Japanese Katakana <-> Hiragana (both direct tsquery and plainto_tsquery).
  let ja_vec = to_tsvector("サクラ カタカナ検索システム", TsConfig::Auto);
  assert!(plainto_tsquery("さくら", TsConfig::Auto).matches(&ja_vec));
  assert!(to_tsquery("かたかな", TsConfig::Auto)?.matches(&ja_vec));

  // Korean particles, German umlauts, French accents, Spanish, Russian, Arabic, Greek.
  assert!(
    plainto_tsquery("검색", TsConfig::Auto)
      .matches(&to_tsvector("검색을 실행합니다", TsConfig::Auto))
  );
  assert!(
    plainto_tsquery("über", TsConfig::German)
      .matches(&to_tsvector("uber system", TsConfig::German))
  );
  assert!(
    plainto_tsquery("cafe", TsConfig::French).matches(&to_tsvector("Café noir", TsConfig::French))
  );
  assert!(
    plainto_tsquery("ciudad", TsConfig::Spanish)
      .matches(&to_tsvector("ciudades grandes", TsConfig::Spanish))
  );
  assert!(
    plainto_tsquery("сервер", TsConfig::Russian)
      .matches(&to_tsvector("серверов базы", TsConfig::Russian))
  );
  assert!(
    plainto_tsquery("كتب", TsConfig::Arabic)
      .matches(&to_tsvector("الكتب المفيدة", TsConfig::Arabic))
  );
  assert!(
    plainto_tsquery("λογος", TsConfig::Greek)
      .matches(&to_tsvector("λόγος ἀληθής", TsConfig::Greek))
  );

  // Hyphen compounds, formatted numbers, version strings.
  let compound = to_tsvector(
    "state-of-the-art architecture v1.2.3 cost 1,000.50",
    TsConfig::Auto,
  );
  assert!(to_tsquery("state", TsConfig::Auto)?.matches(&compound));
  assert!(to_tsquery("art", TsConfig::Auto)?.matches(&compound));
  assert!(to_tsquery("state-of-the-art", TsConfig::Auto)?.matches(&compound));
  assert!(to_tsquery("1000.5", TsConfig::Auto)?.matches(&compound));
  assert!(to_tsquery("v1.2.3", TsConfig::Auto)?.matches(&compound));
  Ok(())
}

#[test]
fn phrase_websearch_prefix_weight_and_builtin() -> TestResult {
  let doc = to_tsvector("Cutting sharp tools rapidly", TsConfig::Auto);
  let phrase = phraseto_tsquery("cutting tools", TsConfig::Auto);
  assert!(!phrase.matches(&doc));

  let exact_phrase = phraseto_tsquery("cutting sharp tools", TsConfig::Auto);
  assert!(exact_phrase.matches(&doc));
  // Display round-trip keeps OR-group precedence intact inside `<->`.
  let reparsed = TsQuery::parse(&exact_phrase.to_string())?;
  assert!(reparsed.matches(&doc));

  // Websearch syntax: OR and -negation.
  let web_or = websearch_to_tsquery("\"cutting sharp\" OR laser", TsConfig::Auto);
  assert!(web_or.matches(&doc));
  let web_q = websearch_to_tsquery("\"cutting sharp\" -broken", TsConfig::Auto);
  assert!(web_q.matches(&doc));
  let broken_doc = to_tsvector("cutting sharp broken tools", TsConfig::Auto);
  assert!(!web_q.matches(&broken_doc));

  // Prefix `:*` matching, including canonical variant expansion and empty prefix rejection.
  assert!(to_tsquery("cut:*", TsConfig::Auto)?.matches(&doc));
  assert!(eval_tsvector_match(&doc.to_string(), "'cut':*")?);
  assert!(!to_tsquery("'':*", TsConfig::Auto)?.matches(&doc));
  assert!(
    to_tsquery("'數據':*", TsConfig::Auto)?.matches(&to_tsvector("数据库系统", TsConfig::Auto))
  );
  assert_eq!(
    ts_rank(
      &to_tsquery("!('alpha' <-> 'beta')", TsConfig::Auto)?,
      &to_tsvector("gamma delta", TsConfig::Auto)
    ),
    0.0
  );

  // Stopword-only plainto_tsquery yields empty query evaluating safely to false / 0.0.
  let empty_q = text_datum(eval_text_fn(
    FuncId::PlaintoTsquery,
    &["english", "the and"],
  )?);
  assert_eq!(
    eval_text_fn(FuncId::TsvectorMatch, &[&doc.to_string(), &empty_q])?,
    OwnedDatum::Bool(false)
  );
  assert_eq!(
    eval_text_fn(FuncId::TsRank, &[&doc.to_string(), &empty_q])?,
    OwnedDatum::Float8(0.0)
  );

  // setweight, strip, concat, ts_rank, ts_rank_cd through eval_row.
  let a_vec = text_datum(eval_text_fn(
    FuncId::Setweight,
    &[
      &to_tsvector("database engine", TsConfig::Auto).to_string(),
      "A",
    ],
  )?);
  let b_vec = text_datum(eval_text_fn(
    FuncId::Setweight,
    &[
      &to_tsvector("query planner", TsConfig::Auto).to_string(),
      "B",
    ],
  )?);
  let merged = text_datum(eval_text_fn(FuncId::TsvectorConcat, &[&a_vec, &b_vec])?);
  let stripped = text_datum(eval_text_fn(FuncId::Strip, &[&merged])?);
  assert!(
    TsVector::parse(&stripped)?
      .find("planner")
      .is_some_and(|l| l.position_cnt() == 0)
  );

  let q = text_datum(eval_text_fn(FuncId::PhrasetoTsquery, &["database engine"])?);
  let OwnedDatum::Float8(rank_a) = eval_text_fn(FuncId::TsRank, &[&merged, &q])? else {
    panic!("expected float8 rank");
  };
  let OwnedDatum::Float8(rank_cd) = eval_text_fn(FuncId::TsRankCd, &[&merged, &q])? else {
    panic!("expected float8 rank_cd");
  };
  assert!(rank_a > 0.0);
  assert!(rank_cd >= rank_a);
  assert!(
    ts_rank_cd(
      &phraseto_tsquery("database engine", TsConfig::Auto),
      &TsVector::parse(&merged)?
    ) > 0.0
  );

  // Per-position weights and weight-scoped tsquery filtering.
  let weighted = TsVector::parse("'cat':1A,2B 'quick':3A 'fox':4B")?;
  assert_eq!(
    TsVector::decode(&weighted.encode()?)?,
    weighted,
    "per-position weights must round-trip binary encode/decode"
  );
  assert_eq!(weighted.to_string(), "'cat':1A,2B 'fox':4B 'quick':3A");
  assert!(TsQuery::parse("cat:A")?.matches(&weighted));
  assert!(TsQuery::parse("cat:AB")?.matches(&weighted));
  assert!(!TsQuery::parse("cat:C")?.matches(&weighted));
  assert!(!TsQuery::parse("fox:A")?.matches(&weighted));
  assert!(TsQuery::parse("fox:AB")?.matches(&weighted));
  assert!(TsQuery::parse("quick:A <-> fox:B")?.matches(&weighted));
  assert!(!TsQuery::parse("quick:B <-> fox:B")?.matches(&weighted));

  let a_cat = to_tsvector("cat", TsConfig::Simple).setweight(b'A');
  let b_cat = to_tsvector("cat", TsConfig::Simple).setweight(b'B');
  let combined = a_cat.concat(b_cat);
  assert!(TsQuery::parse("cat:A")?.matches(&combined));
  assert!(TsQuery::parse("cat:B")?.matches(&combined));
  assert!(!TsQuery::parse("cat:C")?.matches(&combined));
  Ok(())
}
