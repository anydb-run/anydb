use anydb_valkey_search::CursorReply;
mod common;

use core::mem::size_of;

use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  AggPipeline, AggRow, AggStage, AggValue, AggregateReply, Document, IndexSchema, SearchEngine,
};
use common::{Fixture, block_on};

fn corpus() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = Fixture::new().engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema.add_numeric("price").unwrap();
    schema.add_numeric("qty").unwrap();
    engine.create_index(schema).await.unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .text("title", "apple")
        .tag("category", "fruit")
        .number("price", 10.0)
        .number("qty", 2.0),
      Document::new(2, "doc:2")
        .text("title", "banana")
        .tag("category", "fruit")
        .number("price", 20.0)
        .number("qty", 1.0),
      Document::new(3, "doc:3")
        .text("title", "carrot")
        .tag("category", "veg")
        .number("price", 30.0)
        .number("qty", 3.0),
      Document::new(4, "doc:4")
        .text("title", "apple pie")
        .tag("category", "veg")
        .number("price", 40.0)
        .number("qty", 1.0),
    ];
    for doc in doc_li {
      engine.add_document("idx", doc).await.unwrap();
    }
  });
  engine
}

fn number(row: &AggRow, field: &str) -> f64 {
  row
    .value_map
    .get(field)
    .and_then(AggValue::as_number)
    .unwrap()
}

fn text<'a>(row: &'a AggRow, field: &str) -> &'a str {
  row
    .value_map
    .get(field)
    .and_then(AggValue::as_text)
    .unwrap()
}

fn grouped(reply: &AggregateReply) -> Vec<&AggRow> {
  reply
    .row_li
    .iter()
    .filter(|row| row.value_map.contains_key(&Box::from("category")))
    .collect()
}

#[test]
fn groups_and_reduces_every_function() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg_price",
      "REDUCE",
      "MIN",
      "1",
      "@price",
      "AS",
      "lo",
      "REDUCE",
      "MAX",
      "1",
      "@price",
      "AS",
      "hi",
      "REDUCE",
      "STDDEV",
      "1",
      "@price",
      "AS",
      "stddev",
      "REDUCE",
      "VAR",
      "1",
      "@price",
      "AS",
      "var",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@title",
      "AS",
      "titles",
      "SORTBY",
      "2",
      "@total",
      "DESC",
      "LIMIT",
      "0",
      "10",
    ],
  ))
  .unwrap();
  let row_li = grouped(&reply);
  assert_eq!(row_li.len(), 2);
  assert_eq!(text(row_li[0], "category"), "veg");
  assert_eq!(number(row_li[0], "cnt"), 2.0);
  assert_eq!(number(row_li[0], "total"), 70.0);
  assert_eq!(number(row_li[0], "avg_price"), 35.0);
  assert_eq!(number(row_li[0], "lo"), 30.0);
  assert_eq!(number(row_li[0], "hi"), 40.0);
  assert_eq!(number(row_li[0], "stddev"), 5.0);
  assert_eq!(number(row_li[0], "var"), 25.0);
  assert_eq!(number(row_li[0], "titles"), 2.0);
  assert_eq!(text(row_li[1], "category"), "fruit");
  assert_eq!(number(row_li[1], "total"), 30.0);
}

#[test]
fn applies_filters_and_limits() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "APPLY",
      "@price * @qty",
      "AS",
      "line",
      "FILTER",
      "@line >= 20",
      "SORTBY",
      "2",
      "@line",
      "DESC",
      "LIMIT",
      "0",
      "2",
    ],
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "line"), 90.0);
  assert_eq!(number(&reply.row_li[1], "line"), 40.0);
}

#[test]
fn reduces_without_grouping() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@category",
      "AS",
      "categories",
    ],
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 1);
  let row = &reply.row_li[0];
  assert_eq!(number(row, "cnt"), 4.0);
  assert_eq!(number(row, "total"), 100.0);
  assert_eq!(number(row, "avg"), 25.0);
  assert_eq!(number(row, "categories"), 2.0);
}

#[test]
fn aggregates_only_query_matches() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "@category:{fruit}",
    &[
      "REDUCE", "COUNT", "0", "AS", "cnt", "REDUCE", "SUM", "1", "@price", "AS", "total",
    ],
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 1);
  assert_eq!(number(&reply.row_li[0], "cnt"), 2.0);
  assert_eq!(number(&reply.row_li[0], "total"), 30.0);
}

#[test]
fn empty_pipeline_returns_documents() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate("idx", "apple", &[])).unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert!(
    reply
      .row_li
      .iter()
      .all(|row| row.value_map.contains_key(&Box::from("title")))
  );
}

#[test]
fn load_and_limit_stage_parse() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "LOAD", "2", "@title", "@price", "SORTBY", "2", "@price", "ASC", "LIMIT", "1", "2",
    ],
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "price"), 20.0);
  assert_eq!(number(&reply.row_li[1], "price"), 30.0);
}

#[test]
fn applies_scalar_functions() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "APPLY",
      "upper(@title)",
      "AS",
      "up",
      "APPLY",
      "sqrt(@price * @price)",
      "AS",
      "root",
      "SORTBY",
      "2",
      "@price",
      "ASC",
      "LIMIT",
      "0",
      "1",
    ],
  ))
  .unwrap();
  let row = &reply.row_li[0];
  assert_eq!(text(row, "up"), "APPLE");
  assert_eq!(number(row, "root"), 10.0);
}

#[test]
fn withcursor_defaults_to_ten_rows() {
  let pipeline = AggPipeline::parse(&["WITHCURSOR"]).unwrap();
  assert_eq!(pipeline.cursor_count, 10);
}

#[test]
fn cursor_reads_the_next_page() {
  let engine = corpus();
  let first = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &["SORTBY", "2", "@price", "ASC", "WITHCURSOR", "COUNT", "2"],
  ))
  .unwrap();
  assert_eq!(first.row_li.len(), 2);
  let cursor = first.cursor.unwrap();
  let reply = block_on(engine.ft_cursor_read("idx", cursor, 1)).unwrap();
  match reply {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 30.0);
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
  let final_page = block_on(engine.ft_cursor_read("idx", cursor, 5)).unwrap();
  match final_page {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 40.0);
      assert!(reply.cursor.is_none());
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
  // The final page deleted the cursor row.
  assert!(!block_on(engine.ft_cursor_del("idx", cursor)).unwrap());
}

#[test]
fn stage_layout_stays_bounded() {
  assert!(size_of::<AggStage>() <= 56);
  assert_eq!(size_of::<AggStage>(), 32);
}

#[test]
fn cursor_max_idle_keeps_the_strict_shared_numeric_grammar() {
  let parsed = AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "42"]).unwrap();
  assert_eq!(parsed.max_idle_ms, 42);
  let malformed = AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "bad"]).unwrap_err();
  assert_eq!(
    malformed.to_string(),
    "aggregate syntax error: invalid MAXIDLE"
  );
  // The strict shared grammar rejects a leading plus sign and redundant
  // leading zeroes instead of silently truncating the value.
  assert!(AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "+42"]).is_err());
  assert!(AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "042"]).is_err());
}
