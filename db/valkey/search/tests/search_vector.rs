use anydb_base::KeyspaceId;
use anydb_valkey_search::{Document, Error, ParamBag, SearchEngine, SearchReply, VectorMetric};
use anydb_valkey_store::ValkeyKeyspace;

fn engine() -> SearchEngine {
  SearchEngine::new(ValkeyKeyspace::new(KeyspaceId::new(5).unwrap(), "valkey"))
}

fn create(metric: &str) -> SearchEngine {
  let mut engine = engine();
  engine
    .ft_create(&[
      "idx",
      "SCHEMA",
      "title",
      "TEXT",
      "category",
      "TAG",
      "vec",
      "VECTOR",
      "FLAT",
      "6",
      "TYPE",
      "FLOAT32",
      "DIM",
      "2",
      "DISTANCE_METRIC",
      metric,
    ])
    .unwrap();
  for doc in doc_li() {
    engine.add_document("idx", doc).unwrap();
  }
  engine
}

fn doc_li() -> Vec<Document> {
  vec![
    Document::new(1, "doc:1")
      .text("title", "one")
      .tag("category", "a")
      .vector("vec", vec![1.0, 0.0]),
    Document::new(2, "doc:2")
      .text("title", "two")
      .tag("category", "b")
      .vector("vec", vec![0.0, 5.0]),
    Document::new(3, "doc:3")
      .text("title", "three")
      .tag("category", "a")
      .vector("vec", vec![2.0, 0.0]),
  ]
}

fn blob(value: &[f32]) -> Vec<u8> {
  value
    .iter()
    .flat_map(|element| element.to_le_bytes())
    .collect()
}

fn knn(engine: &SearchEngine, raw: &str, value: &[f32]) -> SearchReply {
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(value));
  engine
    .ft_search("idx", raw, &["WITHSCORES"], &param_bag)
    .unwrap()
}

fn key_li(reply: &SearchReply) -> Vec<&str> {
  reply.hit_li.iter().map(|hit| hit.key.as_ref()).collect()
}

#[test]
fn orders_by_cosine_distance() {
  let engine = create("COSINE");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3", "doc:2"]);
  assert!((reply.hit_li[0].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 1.0).abs() < 1e-6);
}

#[test]
fn orders_by_l2_distance() {
  let engine = create("L2");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:3", "doc:1", "doc:2"]);
  assert!((reply.hit_li[0].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score - 1.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 29.0_f64.sqrt()).abs() < 1e-5);
}

#[test]
fn orders_by_inner_product_distance() {
  let engine = create("IP");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:3", "doc:1", "doc:2"]);
  assert!((reply.hit_li[0].score + 3.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score + 1.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 1.0).abs() < 1e-6);
}

#[test]
fn combines_knn_with_a_filter_and_ef_runtime() {
  let engine = create("COSINE");
  let filtered = knn(
    &engine,
    "@category:{a}=>[KNN 2 @vec $blob AS score]",
    &[2.0, 0.0],
  );
  assert_eq!(key_li(&filtered), vec!["doc:1", "doc:3"]);
  let limited = knn(
    &engine,
    "*=>[KNN 1 @vec $blob AS score EF_RUNTIME 32]",
    &[2.0, 0.0],
  );
  assert_eq!(key_li(&limited), vec!["doc:1"]);
}

#[test]
fn accepts_decimal_vector_parameters() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_text("blob", "2.0, 0.0");
  let reply = engine
    .ft_search("idx", "*=>[KNN 3 @vec $blob AS score]", &[], &param_bag)
    .unwrap();
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3", "doc:2"]);
}

#[test]
fn rejects_non_finite_and_mismatched_vectors() {
  let mut engine = engine();
  engine
    .ft_create(&[
      "idx",
      "SCHEMA",
      "vec",
      "VECTOR",
      "FLAT",
      "6",
      "TYPE",
      "FLOAT32",
      "DIM",
      "2",
      "DISTANCE_METRIC",
      "COSINE",
    ])
    .unwrap();
  let nan_doc = Document::new(1, "doc:1").vector("vec", vec![1.0, f32::NAN]);
  assert!(matches!(
    engine.add_document("idx", nan_doc),
    Err(Error::VectorNotFinite(_))
  ));
  let inf_doc = Document::new(2, "doc:2").vector("vec", vec![f32::INFINITY, 1.0]);
  assert!(matches!(
    engine.add_document("idx", inf_doc),
    Err(Error::VectorNotFinite(_))
  ));
  let short_doc = Document::new(3, "doc:3").vector("vec", vec![1.0]);
  assert!(matches!(
    engine.add_document("idx", short_doc),
    Err(Error::VectorDim { .. })
  ));
  engine
    .add_document(
      "idx",
      Document::new(4, "doc:4").vector("vec", vec![1.0, 0.0]),
    )
    .unwrap();
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[1.0, 0.0, 0.0]));
  assert!(matches!(
    engine.ft_search("idx", "*=>[KNN 1 @vec $blob AS score]", &[], &param_bag),
    Err(Error::VectorDim { .. })
  ));
  let empty = ParamBag::new();
  assert!(matches!(
    engine.ft_search("idx", "*=>[KNN 1 @vec $blob AS score]", &[], &empty),
    Err(Error::MissingParam(_))
  ));
}

#[test]
fn rejects_knn_on_non_vector_fields() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let err = engine
    .ft_search("idx", "*=>[KNN 1 @title $blob AS score]", &[], &param_bag)
    .unwrap_err();
  assert!(matches!(err, Error::FieldType { .. }));
}

#[test]
fn respects_return_projection_for_knn_scores() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let reply = engine
    .ft_search(
      "idx",
      "*=>[KNN 1 @vec $blob AS score]",
      &["RETURN", "1", "title"],
      &param_bag,
    )
    .unwrap();
  let hit = &reply.hit_li[0];
  assert_eq!(hit.field_li.len(), 1);
  assert_eq!(hit.field_li[0].0.as_ref(), "title");
}

#[test]
fn keeps_metric_names_stable() {
  assert_eq!(
    VectorMetric::from_name("cosine"),
    Some(VectorMetric::Cosine)
  );
  assert_eq!(VectorMetric::from_name("IP"), Some(VectorMetric::Ip));
  assert_eq!(VectorMetric::from_name("L2"), Some(VectorMetric::L2));
  assert_eq!(VectorMetric::from_name("hamming"), None);
}
