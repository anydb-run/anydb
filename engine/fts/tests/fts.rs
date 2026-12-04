//! Tokenizer, `tsvector`/`tsquery`, sharded GIN merge and phrase tests.

use core::ops::{BitAnd, BitOr, Not};
use std::error::Error as StdError;

use anydb_base::IndexId;
use anydb_fts::{
  fts::{TsConfig, TsQuery, TsVector, ts_rank},
  gin::{CHUNK_DOC_CNT, CompactReport, DocSet, GinConfig, MemGinStore, ShardedGin},
};
use anydb_index::Handle;

type TestResult = Result<(), Box<dyn StdError>>;

fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

#[test]
fn english_tokenizer_keeps_position_gaps_over_stopwords() {
  let vector = TsVector::from_text("The quick brown fox", TsConfig::English);
  assert_eq!(vector.position_li("quick"), [2]);
  assert_eq!(vector.position_li("brown"), [3]);
  assert_eq!(vector.position_li("fox"), [4]);
  assert!(!vector.contains("the"));

  let simple = TsVector::from_text("The quick brown fox", TsConfig::Simple);
  assert!(simple.contains("the"));
  assert_eq!(simple.position_li("the"), [1]);

  let repeated = TsVector::from_text("dog dog cat", TsConfig::Simple);
  assert_eq!(repeated.position_li("dog"), [1, 2]);
  let dog_rank = ts_rank(&TsQuery::lexeme("dog"), &repeated);
  let cat_rank = ts_rank(&TsQuery::lexeme("cat"), &repeated);
  assert!(dog_rank > cat_rank, "term frequency must raise the rank");
  assert!(
    ts_rank(&TsQuery::lexeme("zebra"), &repeated) < cat_rank,
    "an absent lexeme ranks below a present one"
  );
}

#[test]
fn phrase_distance_and_boolean_operators() {
  let vector = TsVector::from_text("quick brown fox", TsConfig::Simple);
  assert!(
    TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("brown"), 1)
      .matches(&vector)
  );
  assert!(
    !TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("fox"), 1)
      .matches(&vector)
  );
  assert!(
    TsQuery::lexeme("quick")
      .followed_by(TsQuery::lexeme("fox"), 2)
      .matches(&vector)
  );

  let query = TsQuery::parse("'quick' <-> 'brown'").expect("parse phrase");
  assert!(query.matches(&vector));
  assert!(query.needs_recheck());
  assert!(
    !TsQuery::parse("'brown' <-> 'quick'")
      .expect("parse reversed")
      .matches(&vector)
  );

  let and = TsQuery::lexeme("quick") & TsQuery::lexeme("fox");
  let or = TsQuery::lexeme("zebra") | TsQuery::lexeme("fox");
  let not = !TsQuery::lexeme("zebra");
  assert!(and.matches(&vector));
  assert!(or.matches(&vector));
  assert!(not.matches(&vector));
  assert!(!(TsQuery::lexeme("quick") & TsQuery::lexeme("zebra")).matches(&vector));

  let nested = TsQuery::parse("(quick | zebra) & !lazy").expect("parse nested");
  assert!(nested.matches(&vector));
}

#[test]
fn tsvector_wire_roundtrip_and_text_form() {
  let vector = TsVector::from_text("alpha beta alpha", TsConfig::Simple);
  let encoded = vector.encode();
  assert_eq!(TsVector::decode(&encoded).expect("decode"), vector);

  let parsed = TsVector::parse("'alpha':1,3 'beta':2").expect("parse vector");
  assert_eq!(parsed, vector);
  let merged = TsVector::parse("'alpha':1 'alpha':3 'beta':2").expect("merge duplicates");
  assert_eq!(
    merged, vector,
    "duplicate lexemes must merge their positions"
  );
  let text = parsed.to_string();
  assert_eq!(
    TsVector::parse(&text).expect("reparse"),
    parsed,
    "text form must round-trip: {text}"
  );

  assert!(TsVector::decode(&[0xFF]).is_err());
}

#[test]
fn merged_lexeme_weights_keep_the_highest_priority() {
  for (input, expected) in [
    ("'foo':1A 'foo':2D", b'A'),
    ("'foo':1D 'foo':2A", b'A'),
    ("'foo':1B 'foo':2C", b'B'),
    ("'foo':1C 'foo':2D", b'C'),
  ] {
    let vector = TsVector::parse(input).expect("parse weighted vector");
    let weight = vector.find("foo").expect("weighted lexeme").weight;
    assert_eq!(weight, expected, "PostgreSQL ranks A above D in {input}");
  }
}

#[test]
fn unrepresentable_lexeme_is_rejected_before_any_write() -> TestResult {
  let cfg = GinConfig::new(1024, IndexId::new(11), None);
  let mut store = MemGinStore::new();
  let mut gin = ShardedGin::open(&mut store, cfg)?;
  let vector = TsVector::parse("'a b':1").expect("parse lexeme with space");
  assert!(gin.insert_vector(&mut store, &handle(1), &vector).is_err());
  assert!(
    store.is_empty(),
    "validation must happen before the first put"
  );
  Ok(())
}

#[test]
fn hundred_thousand_documents_merge_into_shards() -> TestResult {
  const DOC_CNT: usize = 100_000;
  let cfg = GinConfig::new(1024, IndexId::new(7), None);
  let mut store = MemGinStore::new();
  let mut gin = ShardedGin::open(&mut store, cfg)?;

  for doc in 0..DOC_CNT {
    let text = if doc.is_multiple_of(2) {
      "common even word".to_owned()
    } else {
      "common odd word".to_owned()
    };
    let doc_id = gin.insert(&mut store, &handle(doc), &text)?;
    assert_eq!(doc_id as usize, doc);
  }
  assert_eq!(gin.next_doc_id(), DOC_CNT as u64);

  let even_li = gin.search(
    &mut store,
    &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
  )?;
  assert_eq!(even_li.len(), DOC_CNT / 2);
  assert!(even_li.iter().all(|doc| doc.is_multiple_of(2)));

  let report: CompactReport = gin.compact(&mut store)?;
  assert!(report.delta_cnt > DOC_CNT);
  assert!(report.chunk_write_cnt > 0);
  assert_eq!(report.chunk_write_cnt % 2, 0, "two lexemes per shard chunk");

  let after_li = gin.search(
    &mut store,
    &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
  )?;
  assert_eq!(after_li, even_li);

  let odd_li = gin.search(&mut store, &TsQuery::lexeme("odd"))?;
  assert_eq!(odd_li.len(), DOC_CNT / 2);
  assert!(odd_li.iter().all(|doc| !doc.is_multiple_of(2)));

  // The default chunk covers 2^16 documents, so 100k documents occupy two
  // shards and the intersection streams across both.
  let common_set = gin.lexeme_doc_set(&mut store, "common")?;
  assert_eq!(common_set.chunk_cnt(), 2);
  assert_eq!(common_set.len(), DOC_CNT as u64);

  // A second pass has nothing left to merge.
  let empty = gin.compact(&mut store)?;
  assert_eq!(empty.delta_cnt, 0);
  Ok(())
}

#[test]
fn phrase_search_verifies_stored_vectors_after_compaction() -> TestResult {
  let cfg = GinConfig::new(1024, IndexId::new(8), None);
  let mut store = MemGinStore::new();
  let mut gin = ShardedGin::open(&mut store, cfg)?;
  gin.insert(&mut store, &handle(1), "quick brown fox")?;
  gin.insert(&mut store, &handle(2), "quick red fox")?;
  gin.insert(&mut store, &handle(3), "brown quick fox")?;

  let exact = TsQuery::parse("'quick' <-> 'brown'").expect("parse");
  let mut hit_li = gin.search(&mut store, &exact)?;
  hit_li.sort_unstable();
  assert_eq!(hit_li, [0]);

  let distance = TsQuery::parse("'quick' <2> 'fox'").expect("parse distance");
  let mut hit_li = gin.search(&mut store, &distance)?;
  hit_li.sort_unstable();
  assert_eq!(hit_li, [0, 1]);

  let _ = gin.compact(&mut store)?;
  let mut hit_li = gin.search(&mut store, &exact)?;
  hit_li.sort_unstable();
  assert_eq!(hit_li, [0], "compaction must not change phrase semantics");
  Ok(())
}

#[test]
fn negated_phrase_rechecks_documents_with_reordered_terms() -> TestResult {
  let cfg = GinConfig::new(1024, IndexId::new(12), None);
  let mut store = MemGinStore::new();
  let mut gin = ShardedGin::open(&mut store, cfg)?;
  let reordered = gin.insert(&mut store, &handle(1), "brown quick")?;
  let in_order = gin.insert(&mut store, &handle(2), "quick brown")?;
  let unrelated = gin.insert(&mut store, &handle(3), "quick red")?;

  let query = TsQuery::parse("!('quick' <-> 'brown')").expect("parse negated phrase");
  let mut hit_li = gin.search(&mut store, &query)?;
  hit_li.sort_unstable();
  assert_eq!(
    hit_li,
    [reordered, unrelated],
    "a reordered phrase must not be subtracted as if it matched"
  );

  let _ = gin.compact(&mut store)?;
  let mut hit_li = gin.search(&mut store, &query)?;
  hit_li.sort_unstable();
  assert_eq!(
    hit_li,
    [reordered, unrelated],
    "compaction must preserve negated phrase semantics"
  );
  assert!(!hit_li.contains(&in_order));
  Ok(())
}

#[test]
fn delete_and_reinsert_apply_tombstones() -> TestResult {
  let cfg = GinConfig::new(1024, IndexId::new(9), None);
  let mut store = MemGinStore::new();
  let mut gin = ShardedGin::open(&mut store, cfg)?;
  let first = gin.insert(&mut store, &handle(7), "alpha beta")?;
  assert_eq!(gin.search(&mut store, &TsQuery::lexeme("alpha"))?, [first]);

  assert_eq!(gin.delete(&mut store, &handle(7))?, Some(first));
  assert!(
    gin
      .search(&mut store, &TsQuery::lexeme("alpha"))?
      .is_empty()
  );
  let _ = gin.compact(&mut store)?;
  assert!(
    gin
      .search(&mut store, &TsQuery::lexeme("alpha"))?
      .is_empty()
  );

  let second = gin.insert(&mut store, &handle(7), "alpha gamma")?;
  assert_ne!(first, second);
  assert_eq!(gin.search(&mut store, &TsQuery::lexeme("alpha"))?, [second]);
  assert!(gin.search(&mut store, &TsQuery::lexeme("beta"))?.is_empty());
  Ok(())
}

#[test]
fn opening_an_index_continues_the_monotonic_document_id() -> TestResult {
  let cfg = GinConfig::new(1024, IndexId::new(10), None);
  let mut store = MemGinStore::new();
  {
    let mut gin = ShardedGin::open(&mut store, cfg)?;
    gin.insert(&mut store, &handle(1), "one")?;
    gin.insert(&mut store, &handle(2), "two")?;
  }
  let mut reopened = ShardedGin::open(&mut store, cfg)?;
  let next = reopened.next_doc_id();
  assert!(next >= 2, "the watermark must never move backwards");
  let doc_id = reopened.insert(&mut store, &handle(3), "three")?;
  assert_eq!(doc_id, next);
  assert_eq!(
    reopened.search(&mut store, &TsQuery::lexeme("three"))?,
    [doc_id]
  );
  Ok(())
}

#[test]
fn doc_set_streams_32_bit_chunks() {
  let mut left = DocSet::new();
  let mut right = DocSet::new();
  left.insert(3);
  left.insert(CHUNK_DOC_CNT + 5);
  right.insert(CHUNK_DOC_CNT + 5);
  right.insert(CHUNK_DOC_CNT + 6);
  left.and_assign(&right);
  assert_eq!(left.iter().collect::<Vec<_>>(), [CHUNK_DOC_CNT + 5]);

  let universe = DocSet::universe(CHUNK_DOC_CNT + 6);
  assert_eq!(universe.len(), CHUNK_DOC_CNT + 7);
  assert!(universe.contains(CHUNK_DOC_CNT + 6));
}

#[test]
fn operators_are_exposed_by_the_query_type() {
  // Exercise the operator traits directly so a signature change is caught.
  let and: TsQuery = TsQuery::lexeme("a").bitand(TsQuery::lexeme("b"));
  let or: TsQuery = TsQuery::lexeme("a").bitor(TsQuery::lexeme("b"));
  let not: TsQuery = TsQuery::lexeme("a").not();
  assert!(matches!(and, TsQuery::And(_)));
  assert!(matches!(or, TsQuery::Or(_)));
  assert!(matches!(not, TsQuery::Not(_)));
}

#[test]
fn gin_supports_multilingual_prefix_compound_and_tombstone() -> anydb_fts::Result<()> {
  let mut store = MemGinStore::default();
  let cfg = GinConfig::new(4096, IndexId::new(9), None).with_tokenizer(TsConfig::Auto);
  let mut gin = ShardedGin::new(cfg)?;

  let h1 = Handle::Int(1);
  let h2 = Handle::Int(2);
  let h3 = Handle::Int(3);

  let d1 = gin.insert(
    &mut store,
    &h1,
    "Cutting state-of-the-art 數據庫 architecture for 1,000.50 users",
  )?;
  let d2 = gin.insert(
    &mut store,
    &h2,
    "Customized 数据库 benchmark with カタカナ support and серверов",
  )?;
  let d3 = gin.insert(&mut store, &h3, "Customer deleted record")?;

  // Prefix scan across deltas before compaction.
  assert_eq!(gin.search(&mut store, &TsQuery::prefix("cut"))?, [d1]);
  assert_eq!(gin.search(&mut store, &TsQuery::prefix("cust"))?, [d2, d3]);

  // Empty query and empty prefix return zero documents.
  assert!(
    gin
      .search(&mut store, &TsQuery::And(Vec::new()))?
      .is_empty()
  );
  assert!(gin.search(&mut store, &TsQuery::prefix(""))?.is_empty());

  // Compound + numeric + multilingual search before compaction.
  assert_eq!(
    gin.search(&mut store, &TsQuery::lexeme("state-of-the-art"))?,
    [d1]
  );
  assert_eq!(gin.search(&mut store, &TsQuery::lexeme("1000.5"))?, [d1]);
  assert_eq!(
    gin.search(&mut store, &TsQuery::lexeme("数据库"))?,
    [d1, d2]
  );
  assert_eq!(gin.search(&mut store, &TsQuery::lexeme("かたかな"))?, [d2]);
  assert_eq!(gin.search(&mut store, &TsQuery::lexeme("сервер"))?, [d2]);

  // Compact shards, tombstone h3, and re-verify prefix + multilingual search.
  gin.compact(&mut store)?;
  gin.delete(&mut store, &h3)?;
  assert_eq!(gin.search(&mut store, &TsQuery::prefix("cust"))?, [d2]);
  assert_eq!(gin.search(&mut store, &TsQuery::prefix("cut"))?, [d1]);
  assert_eq!(
    gin.search(&mut store, &TsQuery::lexeme("数据库"))?,
    [d1, d2]
  );
  Ok(())
}

#[test]
fn policy_cmd_select_applies_to_merge_and_on_conflict_update() {
  use anydb_fts::rls::{Cmd, PolicyCmd};

  assert!(PolicyCmd::Select.applies_to(Cmd::Merge));
  assert!(PolicyCmd::Select.applies_to(Cmd::InsertOnConflictUpdate));
  assert!(!PolicyCmd::Select.applies_to(Cmd::Insert));
  assert!(!PolicyCmd::Select.applies_to(Cmd::Delete));
}

#[test]
fn gin_search_handles_sparse_negative_common_and_prefix_after_compact() -> TestResult {
  let mut store = MemGinStore::default();
  let cfg = GinConfig::new(2042, IndexId::new(11), None).with_tokenizer(TsConfig::English);
  let mut gin = ShardedGin::new(cfg)?;

  let h_neg = Handle::Int(-42);
  let h_sparse = Handle::Int(1_000_000);
  let h_common_8 = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);
  let h_text = Handle::Common(b"tenant-alpha:doc-99".to_vec());

  let d_neg = gin.insert(&mut store, &h_neg, "rust database quick brown fox")?;
  let _ = gin.insert(&mut store, &h_sparse, "sparse database brown")?;
  let _ = gin.insert(&mut store, &h_common_8, "composite handle quick fox")?;
  let d_text = gin.insert(&mut store, &h_text, "text primary key rust search")?;

  let q_phrase = TsQuery::Phrase {
    left: Box::new(TsQuery::lexeme("quick")),
    right: Box::new(TsQuery::lexeme("brown")),
    distance: 1,
  };
  assert_eq!(
    gin.search_handles(&mut store, &q_phrase)?,
    vec![h_neg.clone()]
  );

  let q_and_not = TsQuery::And(vec![
    TsQuery::lexeme("rust"),
    TsQuery::Not(Box::new(TsQuery::lexeme("search"))),
  ]);
  assert_eq!(
    gin.search_handles(&mut store, &q_and_not)?,
    vec![h_neg.clone()]
  );
  assert_eq!(
    gin.resolve_handle_li(&mut store, &[d_neg, d_text])?,
    vec![h_neg.clone(), h_text.clone()]
  );

  // Impossible AND short-circuits even when NOT branch is present.
  let q_empty = TsQuery::And(vec![
    TsQuery::lexeme("nonexistent_lexeme"),
    TsQuery::Not(Box::new(TsQuery::lexeme("rust"))),
  ]);
  assert!(gin.search_handles(&mut store, &q_empty)?.is_empty());

  gin.compact(&mut store)?;
  gin.delete(&mut store, &h_neg)?;

  let fox_handles = gin.search_handles(&mut store, &TsQuery::lexeme("fox"))?;
  assert_eq!(fox_handles, vec![h_common_8.clone()]);

  let prefix_handles = gin.search_handles(&mut store, &TsQuery::prefix("spars"))?;
  assert_eq!(prefix_handles, vec![h_sparse]);

  let key_handles = gin.search_handles(&mut store, &TsQuery::lexeme("search"))?;
  assert_eq!(key_handles, vec![h_text]);
  Ok(())
}

#[test]
fn gin_candidate_set_matches_expression_vector_exactly() -> TestResult {
  // Residual elision drops `to_tsvector(cfg, col) @@ q` only when the index
  // was built with the same config, so every candidate must match the
  // expression vector exactly under both `simple` and `auto`.
  let doc_li = [
    "PostgreSQL full text search",
    "数据库 查询 优化 引擎",
    "Cutting sharp tools rapidly",
    "数据库 benchmark with カタカナ support and серверов",
    "quick brown fox jumps",
  ];
  let query_li = [
    TsQuery::and_li(vec![
      TsQuery::lexeme("postgresql"),
      TsQuery::lexeme("search"),
    ]),
    TsQuery::lexeme("数据库"),
    TsQuery::lexeme("quick").followed_by(TsQuery::lexeme("brown"), 1),
    TsQuery::prefix("серв"),
    TsQuery::parse("'数据库' <-> '查询'").expect("parse phrase"),
  ];
  for cfg in [TsConfig::Simple, TsConfig::Auto] {
    let mut store = MemGinStore::default();
    let mut gin = ShardedGin::new(GinConfig::new(2077, IndexId::new(3), None).with_tokenizer(cfg))?;
    let mut vec_li = Vec::new();
    for (idx, text) in doc_li.iter().enumerate() {
      let handle = handle(idx);
      gin.insert(&mut store, &handle, text)?;
      vec_li.push((handle, TsVector::from_text(text, cfg)));
    }
    for query in &query_li {
      let handle_li = gin.search_handles(&mut store, query)?;
      for (handle, vector) in &vec_li {
        let in_index = handle_li.contains(handle);
        assert_eq!(
          in_index,
          query.matches(vector),
          "config {cfg:?} must index {handle:?} exactly for {query:?}"
        );
      }
    }
  }
  Ok(())
}
