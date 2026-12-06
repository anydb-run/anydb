//! Tokenizer, `tsvector`/`tsquery`, stateless sharded GIN merge and phrase tests.

use core::ops::{BitAnd, BitOr, Not};
use std::{collections::BTreeMap, error::Error as StdError, ops::Bound};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, MemAutoIdStore};
use anydb_base::{DatabaseId, IndexId, TenantId, TimeoutBudget};
use anydb_fts::{
  KvPair,
  gin::{
    CHUNK_DOC_CNT, CompactReport, DocSet, GinConfig, GinDocKey, GinStore, GinWriteKey, ShardedGin,
  },
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, WeightMask, ts_rank};
use anydb_index::Handle;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;

/// Ordered in-memory [`GinStore`] used only by these integration tests.
#[derive(Default)]
struct MemGinStore {
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemGinStore {
  fn new() -> Self {
    Self::default()
  }
}

impl GinStore for MemGinStore {
  async fn get(
    &mut self,
    key: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Option<Vec<u8>>> {
    Ok(self.map.get(key).cloned())
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<Option<Vec<u8>>>> {
    Ok(
      key_li
        .iter()
        .map(|key| self.map.get(key).cloned())
        .collect(),
    )
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }

  async fn delete(&mut self, key: &[u8], _budget: TimeoutBudget) -> anydb_fts::Result<()> {
    self.map.remove(key);
    Ok(())
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    _budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<KvPair>> {
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let take = limit as usize;
    let row_li = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .take(take)
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .take(take)
    };
    Ok(
      row_li
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect(),
    )
  }
}

/// Builds one shared document-number sequence.
fn allocator() -> BoundedAutoIdCache<MemAutoIdStore> {
  BoundedAutoIdCache::new(MemAutoIdStore::new(), AutoIdCfg::default()).expect("allocator")
}

/// Document-number context shared by every test write.
fn write() -> GinWriteKey {
  GinWriteKey::new(
    GinDocKey::new(TenantId(1), DatabaseId(1)),
    0,
    TimeoutBudget::empty(),
  )
}

fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

#[test]
fn english_tokenizer_keeps_position_gaps_over_stopwords() {
  let vector = TsVector::from_text("The quick brown fox", TsConfig::English);
  assert_eq!(vector.position_li("quick").collect::<Vec<_>>(), [2]);
  assert_eq!(vector.position_li("brown").collect::<Vec<_>>(), [3]);
  assert_eq!(vector.position_li("fox").collect::<Vec<_>>(), [4]);
  assert!(!vector.contains("the"));

  let simple = TsVector::from_text("The quick brown fox", TsConfig::Simple);
  assert!(simple.contains("the"));
  assert_eq!(simple.position_li("the").collect::<Vec<_>>(), [1]);

  let repeated = TsVector::from_text("dog dog cat", TsConfig::Simple);
  assert_eq!(repeated.position_li("dog").collect::<Vec<_>>(), [1, 2]);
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
  let encoded = vector.encode().expect("encode");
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
    let weight = vector.find("foo").expect("weighted lexeme").weight();
    assert_eq!(weight, expected, "PostgreSQL ranks A above D in {input}");
  }
}

#[test]
fn every_utf8_lexeme_is_indexable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(11), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();
    for (offset, lexeme) in ["a b", "_lead", "x@y", "#tag", "100%"].iter().enumerate() {
      let vector = TsVector::parse(&format!("'{lexeme}':1")).expect("parse lexeme");
      gin
        .insert(&mut store, &alloc, write(), &handle(offset), &vector)
        .await?;
      assert_eq!(
        gin
          .search(&mut store, &TsQuery::lexeme(lexeme), TimeoutBudget::empty())
          .await?,
        [offset as u64 + 1],
        "memcomparable escaping must keep {lexeme:?} searchable"
      );
    }
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn hundred_thousand_documents_merge_into_shards() -> TestResult {
  const DOC_CNT: usize = 100_000;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(7), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();

    for doc in 0..DOC_CNT {
      let text = if doc.is_multiple_of(2) {
        "common even word"
      } else {
        "common odd word"
      };
      let doc_id = gin
        .insert_text(&mut store, &alloc, write(), &handle(doc), text)
        .await?;
      assert_eq!(doc_id, doc as u64 + 1);
    }

    let even_li = gin
      .search(
        &mut store,
        &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(even_li.len(), DOC_CNT / 2);
    assert!(
      even_li.iter().all(|doc| (doc - 1).is_multiple_of(2)),
      "even source rows keep odd one-based document numbers"
    );

    let report: CompactReport = gin.compact(&mut store, TimeoutBudget::empty()).await?;
    assert!(report.delta_cnt > DOC_CNT);
    assert!(report.chunk_write_cnt > 0);
    assert_eq!(report.chunk_write_cnt % 2, 0, "two lexemes per shard chunk");

    let after_li = gin
      .search(
        &mut store,
        &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(after_li, even_li);

    let odd_li = gin
      .search(&mut store, &TsQuery::lexeme("odd"), TimeoutBudget::empty())
      .await?;
    assert_eq!(odd_li.len(), DOC_CNT / 2);
    assert!(odd_li.iter().all(|doc| !(doc - 1).is_multiple_of(2)));

    // The default chunk covers 2^16 documents, so 100k documents occupy two
    // shards and the intersection streams across both.
    let common_set = gin
      .lexeme_doc_set(&mut store, "common", TimeoutBudget::empty())
      .await?;
    assert_eq!(common_set.chunk_cnt(), 2);
    assert_eq!(common_set.len(), DOC_CNT as u64);

    // A second pass has nothing left to merge.
    let empty = gin.compact(&mut store, TimeoutBudget::empty()).await?;
    assert_eq!(empty.delta_cnt, 0);
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn phrase_search_verifies_stored_vectors_after_compaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(8), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();
    let first = gin
      .insert_text(&mut store, &alloc, write(), &handle(1), "quick brown fox")
      .await?;
    let second = gin
      .insert_text(&mut store, &alloc, write(), &handle(2), "quick red fox")
      .await?;
    gin
      .insert_text(&mut store, &alloc, write(), &handle(3), "brown quick fox")
      .await?;

    let exact = TsQuery::parse("'quick' <-> 'brown'").expect("parse");
    let mut hit_li = gin
      .search(&mut store, &exact, TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first]);

    let distance = TsQuery::parse("'quick' <2> 'fox'").expect("parse distance");
    let mut hit_li = gin
      .search(&mut store, &distance, TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first, second]);

    let _ = gin.compact(&mut store, TimeoutBudget::empty()).await?;
    let mut hit_li = gin
      .search(&mut store, &exact, TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [first],
      "compaction must not change phrase semantics"
    );
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn negated_phrase_rechecks_documents_with_reordered_terms() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(12), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();
    let reordered = gin
      .insert_text(&mut store, &alloc, write(), &handle(1), "brown quick")
      .await?;
    let in_order = gin
      .insert_text(&mut store, &alloc, write(), &handle(2), "quick brown")
      .await?;
    let unrelated = gin
      .insert_text(&mut store, &alloc, write(), &handle(3), "quick red")
      .await?;

    let query = TsQuery::parse("!('quick' <-> 'brown')").expect("parse negated phrase");
    let mut hit_li = gin
      .search(&mut store, &query, TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "a reordered phrase must not be subtracted as if it matched"
    );

    let _ = gin.compact(&mut store, TimeoutBudget::empty()).await?;
    let mut hit_li = gin
      .search(&mut store, &query, TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "compaction must preserve negated phrase semantics"
    );
    assert!(!hit_li.contains(&in_order));
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn not_inside_phrase_keeps_position_level_candidates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1030, IndexId::new(13), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();
    let doc_li = [(handle(1), "a c b"), (handle(2), "a b"), (handle(3), "c b")];
    let mut indexed_li = Vec::new();
    for (handle, text) in doc_li {
      let doc_id = gin
        .insert_text(&mut store, &alloc, write(), &handle, text)
        .await?;
      indexed_li.push((doc_id, TsVector::from_text(text, TsConfig::Simple)));
    }

    let query_li = [
      TsQuery::Phrase {
        left: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("a")))),
        right: Box::new(TsQuery::lexeme("b")),
        distance: 1,
      },
      TsQuery::Phrase {
        left: Box::new(TsQuery::lexeme("a")),
        right: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("b")))),
        distance: 1,
      },
      TsQuery::Weighted {
        query: Box::new(TsQuery::Not(Box::new(TsQuery::lexeme("a")))),
        weight_mask: WeightMask::A,
      },
    ];
    for query in query_li {
      let mut expected_li: Vec<u64> = indexed_li
        .iter()
        .filter(|(_, vector)| query.matches(vector))
        .map(|(doc_id, _)| *doc_id)
        .collect();
      expected_li.sort_unstable();
      let mut hit_li = gin
        .search(&mut store, &query, TimeoutBudget::empty())
        .await?;
      hit_li.sort_unstable();
      assert_eq!(
        hit_li, expected_li,
        "candidate evaluation must never drop a document the exact recheck matches"
      );
    }
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn delete_and_reinsert_apply_tombstones() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(9), None);
    let mut store = MemGinStore::new();
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();
    let first = gin
      .insert_text(&mut store, &alloc, write(), &handle(7), "alpha beta")
      .await?;
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty()
        )
        .await?,
      [first]
    );

    assert_eq!(
      gin
        .delete(&mut store, &handle(7), TimeoutBudget::empty())
        .await?,
      Some(first)
    );
    assert!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty()
        )
        .await?
        .is_empty()
    );
    let _ = gin.compact(&mut store, TimeoutBudget::empty()).await?;
    assert!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty()
        )
        .await?
        .is_empty()
    );

    let second = gin
      .insert_text(&mut store, &alloc, write(), &handle(7), "alpha gamma")
      .await?;
    assert_ne!(first, second);
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty()
        )
        .await?,
      [second]
    );
    assert!(
      gin
        .search(&mut store, &TsQuery::lexeme("beta"), TimeoutBudget::empty())
        .await?
        .is_empty()
    );
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn stateless_reopen_continues_the_shared_document_sequence() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cfg = GinConfig::new(1024, IndexId::new(10), None);
    let alloc = allocator();
    let mut store = MemGinStore::new();
    let first = {
      let gin = ShardedGin::new(cfg).expect("open");
      gin
        .insert_text(&mut store, &alloc, write(), &handle(1), "one")
        .await?
    };
    // A second operator over the same key space shares no in-memory watermark:
    // the globally unique allocator keeps document numbers monotonic.
    let gin = ShardedGin::new(cfg).expect("reopen");
    let second = gin
      .insert_text(&mut store, &alloc, write(), &handle(2), "two")
      .await?;
    assert!(second > first, "document numbers never move backwards");
    let mut hit_li = gin
      .search(&mut store, &TsQuery::lexeme("two"), TimeoutBudget::empty())
      .await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [second]);
    let mut all_li = gin
      .search(&mut store, &TsQuery::lexeme("one"), TimeoutBudget::empty())
      .await?;
    all_li.sort_unstable();
    assert_eq!(all_li, [first]);
    Ok::<(), anydb_fts::Error>(())
  })?;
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
  let and: TsQuery = TsQuery::lexeme("a").bitand(TsQuery::lexeme("b"));
  let or: TsQuery = TsQuery::lexeme("a").bitor(TsQuery::lexeme("b"));
  let not: TsQuery = TsQuery::lexeme("a").not();
  assert!(matches!(and, TsQuery::And(_)));
  assert!(matches!(or, TsQuery::Or(_)));
  assert!(matches!(not, TsQuery::Not(_)));
}

#[test]
fn gin_supports_multilingual_prefix_compound_and_tombstone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut store = MemGinStore::default();
    let cfg = GinConfig::new(4096, IndexId::new(9), None).with_tokenizer(TsConfig::Auto);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();

    let h1 = Handle::Int(1);
    let h2 = Handle::Int(2);
    let h3 = Handle::Int(3);

    let d1 = gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h1,
        "Cutting state-of-the-art 數據庫 architecture for 1,000.50 users",
      )
      .await?;
    let d2 = gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h2,
        "Customized 数据库 benchmark with カタカナ support and серверов",
      )
      .await?;
    let d3 = gin
      .insert_text(&mut store, &alloc, write(), &h3, "Customer deleted record")
      .await?;

    assert_eq!(
      gin
        .search(&mut store, &TsQuery::prefix("cut"), TimeoutBudget::empty())
        .await?,
      [d1]
    );
    assert_eq!(
      gin
        .search(&mut store, &TsQuery::prefix("cust"), TimeoutBudget::empty())
        .await?,
      [d2, d3]
    );

    assert!(
      gin
        .search(
          &mut store,
          &TsQuery::And(Vec::new()),
          TimeoutBudget::empty()
        )
        .await?
        .is_empty()
    );
    assert!(
      gin
        .search(&mut store, &TsQuery::prefix(""), TimeoutBudget::empty())
        .await?
        .is_empty()
    );

    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("state-of-the-art"),
          TimeoutBudget::empty()
        )
        .await?,
      [d1]
    );
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("1000.5"),
          TimeoutBudget::empty()
        )
        .await?,
      [d1]
    );
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("数据库"),
          TimeoutBudget::empty()
        )
        .await?,
      [d1, d2]
    );
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("かたかな"),
          TimeoutBudget::empty()
        )
        .await?,
      [d2]
    );
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("сервер"),
          TimeoutBudget::empty()
        )
        .await?,
      [d2]
    );

    gin.compact(&mut store, TimeoutBudget::empty()).await?;
    gin.delete(&mut store, &h3, TimeoutBudget::empty()).await?;
    assert_eq!(
      gin
        .search(&mut store, &TsQuery::prefix("cust"), TimeoutBudget::empty())
        .await?,
      [d2]
    );
    assert_eq!(
      gin
        .search(&mut store, &TsQuery::prefix("cut"), TimeoutBudget::empty())
        .await?,
      [d1]
    );
    assert_eq!(
      gin
        .search(
          &mut store,
          &TsQuery::lexeme("数据库"),
          TimeoutBudget::empty()
        )
        .await?,
      [d1, d2]
    );
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn gin_search_handle_li_sparse_negative_common_and_prefix_after_compact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut store = MemGinStore::default();
    let cfg = GinConfig::new(2042, IndexId::new(11), None).with_tokenizer(TsConfig::English);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator();

    let h_neg = Handle::Int(-42);
    let h_sparse = Handle::Int(1_000_000);
    let h_common_8 = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let h_text = Handle::Common(b"tenant-alpha:doc-99".to_vec());

    let d_neg = gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h_neg,
        "rust database quick brown fox",
      )
      .await?;
    gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h_sparse,
        "sparse database brown",
      )
      .await?;
    gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h_common_8,
        "composite handle quick fox",
      )
      .await?;
    let d_text = gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &h_text,
        "text primary key rust search",
      )
      .await?;

    let q_phrase = TsQuery::Phrase {
      left: Box::new(TsQuery::lexeme("quick")),
      right: Box::new(TsQuery::lexeme("brown")),
      distance: 1,
    };
    assert_eq!(
      gin
        .search_handle_li(&mut store, &q_phrase, TimeoutBudget::empty())
        .await?,
      vec![h_neg.clone()]
    );

    let q_and_not = TsQuery::And(vec![
      TsQuery::lexeme("rust"),
      TsQuery::Not(Box::new(TsQuery::lexeme("search"))),
    ]);
    assert_eq!(
      gin
        .search_handle_li(&mut store, &q_and_not, TimeoutBudget::empty())
        .await?,
      vec![h_neg.clone()]
    );
    assert_eq!(
      gin
        .resolve_handle_li(&mut store, &[d_neg, d_text], TimeoutBudget::empty())
        .await?,
      vec![h_neg.clone(), h_text.clone()]
    );

    let q_empty = TsQuery::And(vec![
      TsQuery::lexeme("nonexistent_lexeme"),
      TsQuery::Not(Box::new(TsQuery::lexeme("rust"))),
    ]);
    assert!(
      gin
        .search_handle_li(&mut store, &q_empty, TimeoutBudget::empty())
        .await?
        .is_empty()
    );

    gin.compact(&mut store, TimeoutBudget::empty()).await?;
    gin
      .delete(&mut store, &h_neg, TimeoutBudget::empty())
      .await?;

    let fox_handle_li = gin
      .search_handle_li(&mut store, &TsQuery::lexeme("fox"), TimeoutBudget::empty())
      .await?;
    assert_eq!(fox_handle_li, vec![h_common_8.clone()]);

    let prefix_handle_li = gin
      .search_handle_li(
        &mut store,
        &TsQuery::prefix("spars"),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(prefix_handle_li, vec![h_sparse]);

    let key_handle_li = gin
      .search_handle_li(
        &mut store,
        &TsQuery::lexeme("search"),
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(key_handle_li, vec![h_text]);
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}

#[test]
fn gin_candidate_set_matches_expression_vector_exactly() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
      let gin = ShardedGin::new(GinConfig::new(2077, IndexId::new(3), None).with_tokenizer(cfg))?;
      let alloc = allocator();
      let mut vec_li = Vec::new();
      for (idx, text) in doc_li.iter().enumerate() {
        let handle = handle(idx);
        gin
          .insert_text(&mut store, &alloc, write(), &handle, text)
          .await?;
        vec_li.push((handle, TsVector::from_text(text, cfg)));
      }
      for query in &query_li {
        let handle_li = gin
          .search_handle_li(&mut store, query, TimeoutBudget::empty())
          .await?;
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
    Ok::<(), anydb_fts::Error>(())
  })?;
  Ok(())
}
