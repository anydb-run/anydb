use anydb_base::KeyspaceId;
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  Error, IndexSchema, MAX_QUERY_TOKEN, ParamBag, ParsedQuery, QueryExpr, SearchEngine, VectorAlgo,
  VectorMetric,
};
use anydb_valkey_store::ValkeyKeyspace;

fn engine() -> SearchEngine {
  let mut engine = SearchEngine::new(ValkeyKeyspace::new(KeyspaceId::new(7).unwrap(), "valkey"));
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema.add_tag("color", ",", false).unwrap();
  schema
    .add_vector("vec", VectorAlgo::Flat, 2, VectorMetric::Cosine)
    .unwrap();
  engine.create_index(schema).unwrap();
  engine
}

#[test]
fn bounds_nesting_depth() {
  let raw = format!("{}a{}", "(".repeat(80), ")".repeat(80));
  assert!(matches!(ParsedQuery::parse(&raw), Err(Error::QueryDepth)));
  assert!(ParsedQuery::parse("((-((hello))))").is_ok());
}

#[test]
fn bounds_token_count() {
  let raw = "a ".repeat(MAX_QUERY_TOKEN + 10);
  assert!(matches!(
    ParsedQuery::parse(&raw),
    Err(Error::QueryTokenLimit)
  ));
}

#[test]
fn rejects_malformed_queries() {
  for raw in [
    "",
    "   ",
    "\"unterminated",
    "a )",
    "AND",
    "hello OR",
    "@color:{}",
    "@year:[abc 10]",
    "@year:[10]",
    "*=>[KNN 0 @vec $blob AS score]",
    "*=>[KNN 2 @vec blob AS score]",
    "*=>[KNN 2 @vec $blob BAD 1]",
  ] {
    assert!(ParsedQuery::parse(raw).is_err(), "query should fail: {raw}");
  }
}

fn tag_li(raw: &str) -> Vec<String> {
  match ParsedQuery::parse(raw).unwrap().filter {
    QueryExpr::TagAny { tag_li, .. } => tag_li.into_iter().map(String::from).collect(),
    other => panic!("expected a tag query, got {other:?}"),
  }
}

#[test]
fn parses_escaped_and_punctuated_tag_values() {
  assert_eq!(tag_li(r"@color:{a\|b}"), ["a|b"]);
  assert_eq!(tag_li(r"@color:{a\-b}"), ["a-b"]);
  assert_eq!(tag_li(r"@color:{-foo}"), ["-foo"]);
  assert_eq!(tag_li(r"@color:{c++}"), ["c++"]);
  assert_eq!(tag_li(r"@color:{ns:val}"), ["ns:val"]);
  assert_eq!(tag_li(r"@color:{a\|b|plain}"), ["a|b", "plain"]);
  assert_eq!(tag_li(r"@color:{a\}b}"), ["a}b"]);
  assert!(ParsedQuery::parse(r"@color:{a\|b").is_err());
}

#[test]
fn parses_rich_query_shapes() {
  let parsed =
    ParsedQuery::parse("(hello AND @year:[2015 +inf])=>[KNN 3 @vec $blob AS score EF_RUNTIME 8]")
      .unwrap();
  assert!(parsed.knn.is_some());
  let knn = parsed.knn.unwrap();
  assert_eq!(knn.k, 3);
  assert_eq!(knn.field.as_ref(), "vec");
  assert_eq!(knn.param.as_ref(), "blob");
  assert_eq!(knn.alias.as_ref().map(AsRef::as_ref), Some("score"));
  assert_eq!(knn.ef_runtime, Some(8));
}

#[test]
fn rejects_unknown_search_options() {
  let engine = engine();
  let param_bag = ParamBag::new();
  assert!(matches!(
    engine.ft_search("idx", "*", &["UNKNOWN"], &param_bag),
    Err(Error::InvalidArg(_))
  ));
  assert!(matches!(
    engine.ft_search("idx", "*", &["LIMIT", "0"], &param_bag),
    Err(Error::InvalidArg(_))
  ));
  assert!(matches!(
    engine.ft_search("idx", "*", &["SCORER", "UNKNOWN"], &param_bag),
    Err(Error::InvalidArg(_))
  ));
}

#[test]
fn rejects_bad_aggregate_pipelines() {
  let engine = engine();
  assert!(matches!(
    engine.ft_aggregate("idx", "*", &["UNKNOWN"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    engine.ft_aggregate("idx", "*", &["REDUCE", "COUNT", "0"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    engine.ft_aggregate(
      "idx",
      "*",
      &["APPLY", "@year * 2", "AS", "x", "FILTER", "@x >"]
    ),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    engine.ft_aggregate("idx", "*=>[KNN 1 @vec $blob AS score]", &[]),
    Err(Error::AggregateSyntax(_))
  ));
}

#[test]
fn bounds_aggregate_expression_depth() {
  let engine = engine();
  let expr = format!("{}@year > 1{}", "(".repeat(80), ")".repeat(80));
  let raw = format!("FILTER {expr}");
  let arg_li: Vec<&str> = raw.split(' ').collect();
  assert!(matches!(
    engine.ft_aggregate("idx", "*", &arg_li),
    Err(Error::QueryDepth)
  ));
}
