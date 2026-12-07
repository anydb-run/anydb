use anydb_base::KeyspaceId;
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  Document, Error, IndexSchema, ParamBag, SCORE_FIELD, SearchEngine, SearchOption, SearchReply,
};
use anydb_valkey_store::ValkeyKeyspace;

fn engine() -> SearchEngine {
  SearchEngine::new(ValkeyKeyspace::new(KeyspaceId::new(4).unwrap(), "valkey"))
}

fn corpus() -> SearchEngine {
  let mut engine = engine();
  let mut schema = IndexSchema::new("idx", TsConfig::Auto).unwrap();
  schema.add_text("title", 1.0).unwrap();
  schema.add_text("body", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema.add_tag("color", ",", false).unwrap();
  engine.create_index(schema).unwrap();
  let doc_li = [
    Document::new(1, "doc:1")
      .text("title", "hello rust world")
      .text("body", "systems programming")
      .number("year", 2015.0)
      .tag("color", "red,fast"),
    Document::new(2, "doc:2")
      .text("title", "hello valkey search")
      .text("body", "full text search rust")
      .number("year", 2020.0)
      .tag("color", "blue"),
    Document::new(3, "doc:3")
      .text("title", "multilingual 中文搜索")
      .text("body", "搜索引擎 hello")
      .number("year", 2022.0)
      .tag("color", "red"),
  ];
  for doc in doc_li {
    engine.add_document("idx", doc).unwrap();
  }
  engine
}

fn run(engine: &SearchEngine, raw: &str) -> SearchReply {
  engine.ft_search("idx", raw, &[], &ParamBag::new()).unwrap()
}

fn key_li(reply: &SearchReply) -> Vec<&str> {
  reply.hit_li.iter().map(|hit| hit.key.as_ref()).collect()
}

#[test]
fn matches_terms_and_boolean_operators() {
  let engine = corpus();
  assert_eq!(run(&engine, "hello").total, 3);
  assert_eq!(
    key_li(&run(&engine, "hello AND rust")),
    vec!["doc:1", "doc:2"]
  );
  let or_reply = run(&engine, "rust OR valkey");
  assert_eq!(or_reply.total, 2);
  let not_reply = run(&engine, "hello AND NOT rust");
  assert_eq!(key_li(&not_reply), vec!["doc:3"]);
  let minus_reply = run(&engine, "hello -rust");
  assert_eq!(key_li(&minus_reply), vec!["doc:3"]);
}

#[test]
fn matches_phrases_prefixes_and_fields() {
  let engine = corpus();
  assert_eq!(key_li(&run(&engine, "\"hello rust\"")), vec!["doc:1"]);
  assert_eq!(key_li(&run(&engine, "val*")), vec!["doc:2"]);
  let field_reply = run(&engine, "@title:hello");
  assert_eq!(field_reply.total, 2);
  let body_reply = run(&engine, "@body:hello");
  assert_eq!(key_li(&body_reply), vec!["doc:3"]);
  let prefix_reply = run(&engine, "@title:val*");
  assert_eq!(key_li(&prefix_reply), vec!["doc:2"]);
  let grouped = run(&engine, "@title:(hello OR multilingual)");
  assert_eq!(grouped.total, 3);
  let grouped_and = run(&engine, "@title:(hello AND rust)");
  assert_eq!(key_li(&grouped_and), vec!["doc:1"]);
}

#[test]
fn matches_numeric_ranges_and_tags() {
  let engine = corpus();
  assert_eq!(key_li(&run(&engine, "@year:[2016 2021]")), vec!["doc:2"]);
  let lower = run(&engine, "@year:[(2015 +inf]");
  assert_eq!(lower.total, 2);
  let upper = run(&engine, "@year:[-inf 2015]");
  assert_eq!(key_li(&upper), vec!["doc:1"]);
  let open_high = run(&engine, "@year:[2015 2020)");
  assert_eq!(key_li(&open_high), vec!["doc:1"]);
  assert_eq!(run(&engine, "@color:{red}").total, 2);
  assert_eq!(run(&engine, "@color:{blue|red}").total, 3);
}

#[test]
fn honors_tag_separator_and_case_sensitivity() {
  let mut engine = engine();
  let mut strict = IndexSchema::new("strict", TsConfig::Simple).unwrap();
  strict.add_tag("tags", "|", true).unwrap();
  engine.create_index(strict).unwrap();
  engine
    .add_document("strict", Document::new(1, "doc:1").tag("tags", "Red|Blue"))
    .unwrap();
  assert_eq!(
    engine
      .ft_search("strict", "@tags:{Red}", &[], &ParamBag::new())
      .unwrap()
      .total,
    1
  );
  assert_eq!(
    engine
      .ft_search("strict", "@tags:{red}", &[], &ParamBag::new())
      .unwrap()
      .total,
    0
  );

  let mut relaxed = IndexSchema::new("relaxed", TsConfig::Simple).unwrap();
  relaxed.add_tag("tags", "/", false).unwrap();
  engine.create_index(relaxed).unwrap();
  engine
    .add_document("relaxed", Document::new(2, "doc:2").tag("tags", "Red/Blue"))
    .unwrap();
  assert_eq!(
    engine
      .ft_search("relaxed", "@tags:{red}", &[], &ParamBag::new())
      .unwrap()
      .total,
    1
  );
}

#[test]
fn projects_sorts_and_limits_results() {
  let engine = corpus();
  let sorted = engine
    .ft_search(
      "idx",
      "hello",
      &["SORTBY", "year", "DESC", "LIMIT", "0", "2"],
      &ParamBag::new(),
    )
    .unwrap();
  assert_eq!(sorted.total, 3);
  assert_eq!(key_li(&sorted), vec!["doc:3", "doc:2"]);

  let contentless = engine
    .ft_search(
      "idx",
      "hello",
      &["NOCONTENT", "LIMIT", "0", "1"],
      &ParamBag::new(),
    )
    .unwrap();
  assert!(contentless.hit_li[0].field_li.is_empty());

  let projected = engine
    .ft_search(
      "idx",
      "@title:hello",
      &["RETURN", "1", "title", "AS", "name", "WITHSCORES"],
      &ParamBag::new(),
    )
    .unwrap();
  let hit = &projected.hit_li[0];
  assert_eq!(hit.field_li[0].0.as_ref(), "name");
  assert!(
    hit
      .field_li
      .iter()
      .any(|(name, _)| name.as_ref() == SCORE_FIELD)
  );
  assert!(hit.score > 0.0);
}

#[test]
fn supports_bm25_and_tfidf_scoring() {
  let engine = corpus();
  let bm25 = engine
    .ft_search(
      "idx",
      "rust",
      &["SCORER", "BM25", "WITHSCORES"],
      &ParamBag::new(),
    )
    .unwrap();
  let tfidf = engine
    .ft_search(
      "idx",
      "rust",
      &["SCORER", "TFIDF", "WITHSCORES"],
      &ParamBag::new(),
    )
    .unwrap();
  assert_eq!(bm25.total, 2);
  assert_eq!(tfidf.total, 2);
  assert!(bm25.hit_li.iter().all(|hit| hit.score > 0.0));
  assert!(tfidf.hit_li.iter().all(|hit| hit.score > 0.0));
  assert!((bm25.hit_li[0].score - tfidf.hit_li[0].score).abs() > 1e-9);
  let upper = engine
    .ft_search("idx", "Rust*", &["WITHSCORES"], &ParamBag::new())
    .unwrap();
  assert_eq!(upper.total, 2);
  assert!(upper.hit_li.iter().all(|hit| hit.score > 0.0));
  let opt = SearchOption::parse(&["SCORER", "BM25", "LIMIT", "0", "5"]).unwrap();
  assert_eq!(
    engine
      .search("idx", "rust", &opt, &ParamBag::new())
      .unwrap()
      .total,
    2
  );
}

#[test]
fn scores_prefix_terms_consistently() {
  let mut engine = engine();
  let mut schema = IndexSchema::new("prefix", TsConfig::Auto).unwrap();
  schema.add_text("title", 1.0).unwrap();
  engine.create_index(schema).unwrap();
  engine
    .add_document(
      "prefix",
      Document::new(1, "doc:1").text("title", "running theme"),
    )
    .unwrap();
  for raw in ["running*", "THE*"] {
    let reply = engine
      .ft_search("prefix", raw, &["WITHSCORES"], &ParamBag::new())
      .unwrap();
    assert_eq!(reply.total, 1, "prefix should match one document: {raw}");
    let score = reply.hit_li[0].score;
    assert!(score.is_finite(), "score should be finite: {raw}");
    assert!(score > 0.0, "score should be positive: {raw}");
  }
}

#[test]
fn return_zero_projects_no_fields() {
  let engine = corpus();
  let reply = engine
    .ft_search(
      "idx",
      "hello",
      &["RETURN", "0", "LIMIT", "0", "1"],
      &ParamBag::new(),
    )
    .unwrap();
  assert_eq!(reply.hit_li.len(), 1);
  assert!(reply.hit_li[0].field_li.is_empty());
}

#[test]
fn tokenizes_multilingual_documents() {
  let mut engine = engine();
  let mut schema = IndexSchema::new("zh", TsConfig::Chinese).unwrap();
  schema.add_text("title", 1.0).unwrap();
  engine.create_index(schema).unwrap();
  engine
    .add_document(
      "zh",
      Document::new(1, "doc:1").text("title", "中文搜索引擎"),
    )
    .unwrap();
  engine
    .add_document("zh", Document::new(2, "doc:2").text("title", "英文搜索"))
    .unwrap();
  engine
    .add_document("zh", Document::new(3, "doc:3").text("title", "hello world"))
    .unwrap();
  let reply = engine
    .ft_search("zh", "搜索", &[], &ParamBag::new())
    .unwrap();
  assert_eq!(reply.total, 2);
  let prefix = engine
    .ft_search("zh", "搜索*", &[], &ParamBag::new())
    .unwrap();
  assert_eq!(prefix.total, 2);
}

#[test]
fn rejects_unknown_fields() {
  let engine = corpus();
  let err = engine
    .ft_search("idx", "@missing:hello", &[], &ParamBag::new())
    .unwrap_err();
  assert!(matches!(err, Error::UnknownField(_)));
}
