use anydb_base::KeyspaceId;
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  Document, Error, IndexSchema, ParamBag, SearchEngine, VectorAlgo, VectorMetric,
};
use anydb_valkey_store::ValkeyKeyspace;

fn engine() -> SearchEngine {
  SearchEngine::new(ValkeyKeyspace::new(KeyspaceId::new(3).unwrap(), "valkey"))
}

fn create_args() -> Vec<&'static str> {
  vec![
    "idx",
    "ON",
    "HASH",
    "PREFIX",
    "1",
    "doc:",
    "LANGUAGE",
    "english",
    "SCHEMA",
    "title",
    "TEXT",
    "WEIGHT",
    "2.0",
    "tags",
    "TAG",
    "SEPARATOR",
    "|",
    "CASESENSITIVE",
    "year",
    "NUMERIC",
    "vec",
    "VECTOR",
    "HNSW",
    "8",
    "TYPE",
    "FLOAT32",
    "DIM",
    "3",
    "DISTANCE_METRIC",
    "COSINE",
    "EF_RUNTIME",
    "20",
  ]
}

fn simple_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
}

#[test]
fn creates_reports_and_lists_schema() {
  let mut engine = engine();
  engine.ft_create(&create_args()).unwrap();
  let info = engine.ft_info("idx").unwrap();
  assert_eq!(info.schema.tokenizer, TsConfig::English);
  assert_eq!(info.schema.prefix_li, vec![Box::from("doc:")]);
  let (_, title) = info.schema.field("title").unwrap();
  assert_eq!(title.kind.text_weight(), Some(2.0));
  let (_, tag) = info.schema.field("tags").unwrap();
  assert_eq!(tag.kind.tag_cfg(), Some(("|", true)));
  let (_, vector) = info.schema.field("vec").unwrap();
  assert_eq!(vector.kind.vector_dim(), Some(3));
  assert_eq!(vector.kind.vector_metric(), Some(VectorMetric::Cosine));
  assert_eq!(vector.kind.vector_algo(), Some(VectorAlgo::Hnsw));
  assert_eq!(engine.ft_list(), vec![Box::from("idx")]);
  assert_eq!(info.doc_cnt, 0);
}

#[test]
fn builder_registers_the_same_schema() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  let info = engine.ft_info("idx").unwrap();
  assert_eq!(info.schema.field_li.len(), 2);
  assert_eq!(info.schema.field("title").unwrap().0, 0);
  assert_eq!(info.schema.field("year").unwrap().0, 1);
}

#[test]
fn rejects_duplicate_and_invalid_schemas() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  assert!(matches!(
    engine.create_index(simple_schema()),
    Err(Error::IndexExists(_))
  ));

  let mut duplicate = IndexSchema::new("dup", TsConfig::Simple).unwrap();
  duplicate.add_text("title", 1.0).unwrap();
  assert!(matches!(
    duplicate.add_text("title", 1.0),
    Err(Error::Schema(_))
  ));

  let mut bad_vector = IndexSchema::new("bad", TsConfig::Simple).unwrap();
  assert!(matches!(
    bad_vector.add_vector("vec", VectorAlgo::Flat, 0, VectorMetric::L2),
    Err(Error::Schema(_))
  ));
  assert!(matches!(
    bad_vector.add_text("title", -1.0),
    Err(Error::Schema(_))
  ));

  assert!(matches!(
    engine.ft_create(&["empty", "SCHEMA"]),
    Err(Error::Schema(_))
  ));
  assert!(matches!(
    engine.ft_create(&["broken", "SCHEMA", "field", "UNKNOWN"]),
    Err(Error::Schema(_))
  ));
  assert!(matches!(
    engine.ft_create(&[
      "vec", "SCHEMA", "field", "VECTOR", "FLAT", "2", "TYPE", "FLOAT32", "DIM", "3"
    ]),
    Err(Error::Schema(_))
  ));
}

#[test]
fn indexes_and_removes_documents() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  let doc = Document::new(1, "doc:1")
    .text("title", "hello rust")
    .number("year", 2020.0);
  engine.add_document("idx", doc).unwrap();
  let second = Document::new(2, "doc:2")
    .text("title", "hello valkey")
    .number("year", 2021.0);
  engine.add_document("idx", second).unwrap();
  let info = engine.ft_info("idx").unwrap();
  assert_eq!(info.doc_cnt, 2);
  assert_eq!(info.row_cnt, 8);
  assert!(engine.remove_document("idx", 1).unwrap());
  assert!(!engine.remove_document("idx", 1).unwrap());
  let remaining = engine.ft_info("idx").unwrap();
  assert_eq!(remaining.doc_cnt, 1);
  assert_eq!(remaining.row_cnt, 4);
  engine.ft_dropindex(&["idx", "DD"]).unwrap();
  assert!(matches!(engine.ft_info("idx"), Err(Error::IndexMissing(_))));
  assert!(engine.ft_list().is_empty());
  assert!(matches!(
    engine.ft_dropindex(&["missing"]),
    Err(Error::IndexMissing(_))
  ));
}

#[test]
fn rejects_extra_dropindex_arguments() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  assert!(matches!(
    engine.ft_dropindex(&["idx", "DD", "EXTRA"]),
    Err(Error::InvalidArg(_))
  ));
  assert!(matches!(
    engine.ft_dropindex(&["idx", "EXTRA"]),
    Err(Error::InvalidArg(_))
  ));
  assert!(engine.ft_info("idx").is_ok());
}

#[test]
fn rejects_non_finite_and_mistyped_values() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  let nan_doc = Document::new(1, "doc:1").number("year", f64::NAN);
  assert!(matches!(
    engine.add_document("idx", nan_doc),
    Err(Error::InvalidNumber(_))
  ));
  let mistyped = Document::new(2, "doc:2").text("year", "not a number");
  assert!(matches!(
    engine.add_document("idx", mistyped),
    Err(Error::FieldType { .. })
  ));
  engine
    .add_document(
      "idx",
      Document::new(3, "doc:3")
        .text("title", "ok")
        .number("year", 1.0),
    )
    .unwrap();
}

#[test]
fn failed_update_keeps_previous_document() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  engine
    .add_document(
      "idx",
      Document::new(1, "doc:1")
        .text("title", "original")
        .number("year", 2020.0),
    )
    .unwrap();
  let bad = Document::new(1, "doc:1").number("year", f64::NAN);
  assert!(matches!(
    engine.add_document("idx", bad),
    Err(Error::InvalidNumber(_))
  ));
  assert_eq!(engine.ft_info("idx").unwrap().doc_cnt, 1);
  let reply = engine
    .ft_search("idx", "original", &[], &ParamBag::new())
    .unwrap();
  assert_eq!(reply.total, 1);
}

#[test]
fn enforces_declared_prefixes() {
  let mut engine = engine();
  engine
    .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
    .unwrap();
  engine
    .add_document("idx", Document::new(1, "doc:1").text("title", "hello"))
    .unwrap();
  assert!(matches!(
    engine.add_document("idx", Document::new(2, "other:2").text("title", "hello")),
    Err(Error::PrefixMismatch(_))
  ));
  assert_eq!(engine.ft_info("idx").unwrap().doc_cnt, 1);
}

#[test]
fn validates_fields_on_an_empty_index() {
  let mut engine = engine();
  engine.create_index(simple_schema()).unwrap();
  let param_bag = ParamBag::new();
  assert!(matches!(
    engine.ft_search("idx", "@missing:hello", &[], &param_bag),
    Err(Error::UnknownField(_))
  ));
  assert!(matches!(
    engine.ft_search("idx", "@title:[1 2]", &[], &param_bag),
    Err(Error::FieldType { .. })
  ));
  assert!(matches!(
    engine.ft_search("idx", "*", &["SORTBY", "@missing"], &param_bag),
    Err(Error::SortField(_))
  ));
}

#[test]
fn keeps_index_rows_isolated() {
  let mut engine = engine();
  engine
    .ft_create(&["first", "SCHEMA", "title", "TEXT"])
    .unwrap();
  engine
    .ft_create(&["second", "SCHEMA", "title", "TEXT"])
    .unwrap();
  engine
    .add_document("first", Document::new(1, "doc:1").text("title", "alpha"))
    .unwrap();
  engine
    .add_document("second", Document::new(1, "doc:1").text("title", "beta"))
    .unwrap();
  let param_bag = ParamBag::new();
  let first = engine.ft_search("first", "alpha", &[], &param_bag).unwrap();
  let second = engine.ft_search("second", "beta", &[], &param_bag).unwrap();
  assert_eq!(first.total, 1);
  assert_eq!(second.total, 1);
  assert_eq!(
    engine
      .ft_search("first", "beta", &[], &param_bag)
      .unwrap()
      .total,
    0
  );
  assert_eq!(
    engine
      .ft_search("second", "alpha", &[], &param_bag)
      .unwrap()
      .total,
    0
  );
}

#[test]
fn unknown_index_is_reported() {
  let engine = engine();
  assert!(matches!(engine.index("nope"), Err(Error::IndexMissing(_))));
}
