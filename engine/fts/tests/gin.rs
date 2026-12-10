//! GIN shard merge, compaction and phrase-verification tests.
use anydb_kv_mock::{MockCluster, MockTiKvClient};

use std::error::Error as StdError;

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, TenantId, TimeoutBudget};
use anydb_fts::{
  Result as GinResult,
  gin::{CompactReport, DocSet, GinConfig, GinDocKey, GinWriteKey, ShardedGin, TiKvGinStore},
};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, WeightMask};
use anydb_index::Handle;

use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestError = Box<dyn StdError>;
type Alloc = BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>;

/// Builds one shared document-number sequence over the mock cluster.
fn allocator(cluster: &MockCluster) -> Result<Alloc, TestError> {
  let keyspace = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), keyspace);
  Ok(BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(client),
    AutoIdCfg::default(),
  )?)
}

/// Opens one mock transaction over `cluster`.
async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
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

async fn insert_text(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  alloc: &Alloc,
  handle: &Handle,
  text: &str,
) -> GinResult<u64> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .insert_text(&mut store, alloc, write(), handle, text)
    .await
}

async fn insert_vector(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  alloc: &Alloc,
  handle: &Handle,
  vector: &TsVector,
) -> GinResult<u64> {
  let mut store = TiKvGinStore::new(txn);
  gin.insert(&mut store, alloc, write(), handle, vector).await
}

async fn search(gin: &ShardedGin, txn: &mut SqlTxn<MockTiKvClient>, query: &TsQuery) -> GinResult<Vec<u64>> {
  let mut store = TiKvGinStore::new(txn);
  gin.search(&mut store, query, TimeoutBudget::empty()).await
}

async fn search_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  query: &TsQuery,
) -> GinResult<Vec<Handle>> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .search_handle_li(&mut store, query, TimeoutBudget::empty())
    .await
}

async fn resolve_handle_li(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  doc_id_li: &[u64],
) -> GinResult<Vec<Handle>> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .resolve_handle_li(&mut store, doc_id_li, TimeoutBudget::empty())
    .await
}

async fn delete(gin: &ShardedGin, txn: &mut SqlTxn<MockTiKvClient>, handle: &Handle) -> GinResult<Option<u64>> {
  let mut store = TiKvGinStore::new(txn);
  gin.delete(&mut store, handle, TimeoutBudget::empty()).await
}

async fn compact(gin: &ShardedGin, txn: &mut SqlTxn<MockTiKvClient>) -> GinResult<CompactReport> {
  let mut store = TiKvGinStore::new(txn);
  gin.compact(&mut store, TimeoutBudget::empty()).await
}

async fn compact_pages(
  gin: &ShardedGin,
  txn: &mut SqlTxn<MockTiKvClient>,
  max_page: u32,
) -> GinResult<CompactReport> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .compact_pages(&mut store, max_page, TimeoutBudget::empty())
    .await
}

async fn lexeme_doc_set(gin: &ShardedGin, txn: &mut SqlTxn<MockTiKvClient>, lexeme: &str) -> GinResult<DocSet> {
  let mut store = TiKvGinStore::new(txn);
  gin
    .lexeme_doc_set(&mut store, lexeme, TimeoutBudget::empty())
    .await
}
#[test]
fn every_utf8_lexeme_is_indexable() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(11), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for (offset, lexeme) in ["a b", "_lead", "x@y", "#tag", "100%"].iter().enumerate() {
      let vector = TsVector::parse(&format!("'{lexeme}':1")).expect("parse lexeme");
      insert_vector(&gin, &mut txn, &alloc, &handle(offset), &vector).await?;
      assert_eq!(
        search(&gin, &mut txn, &TsQuery::lexeme(lexeme)).await?,
        [offset as u64 + 1],
        "memcomparable escaping must keep {lexeme:?} searchable"
      );
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn hundred_thousand_documents_merge_into_shards() -> Result<(), TestError> {
  const DOC_CNT: usize = 100_000;
  const BATCH: usize = 10_000;
  const MAX_PAGE: u32 = 32;
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(7), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;

    let mut txn = begin(&cluster).await?;
    for doc in 0..DOC_CNT {
      if doc != 0 && doc.is_multiple_of(BATCH) {
        txn.commit().await?;
        txn = begin(&cluster).await?;
      }
      let text = if doc.is_multiple_of(2) {
        "common even word"
      } else {
        "common odd word"
      };
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(doc), text).await?;
      assert_eq!(doc_id, doc as u64 + 1);
    }
    txn.commit().await?;

    let mut txn = begin(&cluster).await?;
    let even_li = search(
      &gin,
      &mut txn,
      &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
    )
    .await?;
    assert_eq!(even_li.len(), DOC_CNT / 2);
    assert!(
      even_li.iter().all(|doc| (doc - 1).is_multiple_of(2)),
      "even source rows keep odd one-based document numbers"
    );

    let mut total = CompactReport::default();
    loop {
      let mut batch = begin(&cluster).await?;
      let report = compact_pages(&gin, &mut batch, MAX_PAGE).await?;
      total.delta_cnt += report.delta_cnt;
      total.chunk_write_cnt += report.chunk_write_cnt;
      total.chunk_delete_cnt += report.chunk_delete_cnt;
      batch.commit().await?;
      if report.delta_cnt == 0 {
        break;
      }
    }
    assert!(total.delta_cnt > DOC_CNT);
    assert!(total.chunk_write_cnt > 0);
    assert_eq!(total.chunk_write_cnt % 2, 0, "two lexemes per shard chunk");

    let mut txn = begin(&cluster).await?;
    let after_li = search(
      &gin,
      &mut txn,
      &(TsQuery::lexeme("common") & TsQuery::lexeme("even")),
    )
    .await?;
    assert_eq!(after_li, even_li);

    let odd_li = search(&gin, &mut txn, &TsQuery::lexeme("odd")).await?;
    assert_eq!(odd_li.len(), DOC_CNT / 2);
    assert!(odd_li.iter().all(|doc| !(doc - 1).is_multiple_of(2)));

    // The default chunk covers 2^16 documents, so 100k documents occupy two
    // shards and the intersection streams across both.
    let common_set = lexeme_doc_set(&gin, &mut txn, "common").await?;
    assert_eq!(common_set.chunk_cnt(), 2);
    assert_eq!(common_set.len(), DOC_CNT as u64);

    // A second pass has nothing left to merge.
    let empty = compact(&gin, &mut txn).await?;
    assert_eq!(empty.delta_cnt, 0);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn phrase_search_verifies_stored_vectors_after_compaction() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(8), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&gin, &mut txn, &alloc, &handle(1), "quick brown fox").await?;
    let second = insert_text(&gin, &mut txn, &alloc, &handle(2), "quick red fox").await?;
    insert_text(&gin, &mut txn, &alloc, &handle(3), "brown quick fox").await?;

    let exact = TsQuery::parse("'quick' <-> 'brown'").expect("parse");
    let mut hit_li = search(&gin, &mut txn, &exact).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first]);

    let distance = TsQuery::parse("'quick' <2> 'fox'").expect("parse distance");
    let mut hit_li = search(&gin, &mut txn, &distance).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [first, second]);

    let _ = compact(&gin, &mut txn).await?;
    let mut hit_li = search(&gin, &mut txn, &exact).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [first],
      "compaction must not change phrase semantics"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn negated_phrase_rechecks_documents_with_reordered_terms() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(12), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let reordered = insert_text(&gin, &mut txn, &alloc, &handle(1), "brown quick").await?;
    let in_order = insert_text(&gin, &mut txn, &alloc, &handle(2), "quick brown").await?;
    let unrelated = insert_text(&gin, &mut txn, &alloc, &handle(3), "quick red").await?;

    let query = TsQuery::parse("!('quick' <-> 'brown')").expect("parse negated phrase");
    let mut hit_li = search(&gin, &mut txn, &query).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "a reordered phrase must not be subtracted as if it matched"
    );

    let _ = compact(&gin, &mut txn).await?;
    let mut hit_li = search(&gin, &mut txn, &query).await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [reordered, unrelated],
      "compaction must preserve negated phrase semantics"
    );
    assert!(!hit_li.contains(&in_order));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn not_inside_phrase_keeps_position_level_candidates() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1030, IndexId::new(13), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let doc_li = [(handle(1), "a c b"), (handle(2), "a b"), (handle(3), "c b")];
    let mut indexed_li = Vec::new();
    for (handle, text) in doc_li {
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle, text).await?;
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
      let mut hit_li = search(&gin, &mut txn, &query).await?;
      hit_li.sort_unstable();
      assert_eq!(
        hit_li, expected_li,
        "candidate evaluation must never drop a document the exact recheck matches"
      );
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn delete_and_reinsert_apply_tombstones() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(9), None);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let first = insert_text(&gin, &mut txn, &alloc, &handle(7), "alpha beta").await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [first]
    );

    assert_eq!(delete(&gin, &mut txn, &handle(7)).await?, Some(first));
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );
    let _ = compact(&gin, &mut txn).await?;
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha"))
        .await?
        .is_empty()
    );

    let second = insert_text(&gin, &mut txn, &alloc, &handle(7), "alpha gamma").await?;
    assert_ne!(first, second);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [second]
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::lexeme("beta"))
        .await?
        .is_empty()
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn stateless_reopen_continues_the_shared_document_sequence() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(1024, IndexId::new(10), None);
    let alloc = allocator(&cluster)?;
    let first = {
      let gin = ShardedGin::new(cfg).expect("open");
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(1), "one").await?;
      txn.commit().await?;
      doc_id
    };
    // A second operator over the same key space shares no in-memory watermark:
    // the globally unique allocator keeps document numbers monotonic.
    let gin = ShardedGin::new(cfg).expect("reopen");
    let second = {
      let mut txn = begin(&cluster).await?;
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(2), "two").await?;
      txn.commit().await?;
      doc_id
    };
    assert!(second > first, "document numbers never move backwards");
    let mut txn = begin(&cluster).await?;
    let mut hit_li = search(&gin, &mut txn, &TsQuery::lexeme("two")).await?;
    hit_li.sort_unstable();
    assert_eq!(hit_li, [second]);
    let mut all_li = search(&gin, &mut txn, &TsQuery::lexeme("one")).await?;
    all_li.sort_unstable();
    assert_eq!(all_li, [first]);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_supports_multilingual_prefix_compound_and_tombstone() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(9), None).with_tokenizer(TsConfig::Auto);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;

    let h1 = Handle::Int(1);
    let h2 = Handle::Int(2);
    let h3 = Handle::Int(3);

    let d1 = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h1,
      "Cutting state-of-the-art 數據庫 architecture for 1,000.50 users",
    )
    .await?;
    let d2 = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h2,
      "Customized 数据库 benchmark with カタカナ support and серверов",
    )
    .await?;
    let d3 = insert_text(&gin, &mut txn, &alloc, &h3, "Customer deleted record").await?;

    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("cut")).await?, [d1]);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::prefix("cust")).await?,
      [d2, d3]
    );

    assert!(
      search(&gin, &mut txn, &TsQuery::And(Vec::new()))
        .await?
        .is_empty()
    );
    assert!(
      search(&gin, &mut txn, &TsQuery::prefix(""))
        .await?
        .is_empty()
    );

    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("state-of-the-art")).await?,
      [d1]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("1000.5")).await?,
      [d1]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("数据库")).await?,
      [d1, d2]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("かたかな")).await?,
      [d2]
    );
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("сервер")).await?,
      [d2]
    );

    compact(&gin, &mut txn).await?;
    delete(&gin, &mut txn, &h3).await?;
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::prefix("cust")).await?,
      [d2]
    );
    assert_eq!(search(&gin, &mut txn, &TsQuery::prefix("cut")).await?, [d1]);
    assert_eq!(
      search(&gin, &mut txn, &TsQuery::lexeme("数据库")).await?,
      [d1, d2]
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_search_handle_li_sparse_negative_common_and_prefix_after_compact() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(2042, IndexId::new(11), None).with_tokenizer(TsConfig::English);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;

    let h_neg = Handle::Int(-42);
    let h_sparse = Handle::Int(1_000_000);
    let h_common_8 = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let h_text = Handle::Common(b"tenant-alpha:doc-99".to_vec());

    let d_neg = insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h_neg,
      "rust database quick brown fox",
    )
    .await?;
    insert_text(&gin, &mut txn, &alloc, &h_sparse, "sparse database brown").await?;
    insert_text(
      &gin,
      &mut txn,
      &alloc,
      &h_common_8,
      "composite handle quick fox",
    )
    .await?;
    let d_text = insert_text(
      &gin,
      &mut txn,
      &alloc,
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
      search_handle_li(&gin, &mut txn, &q_phrase).await?,
      vec![h_neg.clone()]
    );

    let q_and_not = TsQuery::And(vec![
      TsQuery::lexeme("rust"),
      TsQuery::Not(Box::new(TsQuery::lexeme("search"))),
    ]);
    assert_eq!(
      search_handle_li(&gin, &mut txn, &q_and_not).await?,
      vec![h_neg.clone()]
    );
    assert_eq!(
      resolve_handle_li(&gin, &mut txn, &[d_neg, d_text]).await?,
      vec![h_neg.clone(), h_text.clone()]
    );

    let q_empty = TsQuery::And(vec![
      TsQuery::lexeme("nonexistent_lexeme"),
      TsQuery::Not(Box::new(TsQuery::lexeme("rust"))),
    ]);
    assert!(search_handle_li(&gin, &mut txn, &q_empty).await?.is_empty());

    compact(&gin, &mut txn).await?;
    delete(&gin, &mut txn, &h_neg).await?;

    let fox_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::lexeme("fox")).await?;
    assert_eq!(fox_handle_li, vec![h_common_8.clone()]);

    let prefix_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::prefix("spars")).await?;
    assert_eq!(prefix_handle_li, vec![h_sparse]);

    let key_handle_li = search_handle_li(&gin, &mut txn, &TsQuery::lexeme("search")).await?;
    assert_eq!(key_handle_li, vec![h_text]);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn gin_candidate_set_matches_expression_vector_exactly() -> Result<(), TestError> {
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
      let cluster = MockCluster::new();
      let gin = ShardedGin::new(GinConfig::new(2077, IndexId::new(3), None).with_tokenizer(cfg))?;
      let alloc = allocator(&cluster)?;
      let mut txn = begin(&cluster).await?;
      let mut vec_li = Vec::new();
      for (idx, text) in doc_li.iter().enumerate() {
        let handle = handle(idx);
        insert_text(&gin, &mut txn, &alloc, &handle, text).await?;
        vec_li.push((handle, TsVector::from_text(text, cfg)));
      }
      for query in &query_li {
        let handle_li = search_handle_li(&gin, &mut txn, query).await?;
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
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn injectable_prefix_isolates_posting_and_report_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let alloc = allocator(&cluster)?;
    let cfg = GinConfig::new(1031, IndexId::new(31), None);
    let left = ShardedGin::with_prefix(cfg, b"v1V1".as_slice())?;
    let right = ShardedGin::with_prefix(cfg, b"v2V1".as_slice())?;
    let mut txn = begin(&cluster).await?;
    let doc_id = insert_text(&left, &mut txn, &alloc, &handle(1), "alpha beta").await?;
    let lexical = search(&right, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert!(lexical.is_empty(), "logical prefixes must not share rows");
    let hit_li = search(&left, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert_eq!(hit_li, vec![doc_id]);

    let mut store = TiKvGinStore::new(&mut txn);
    let stat = left
      .doc_stat(&mut store, doc_id, TimeoutBudget::empty())
      .await?
      .ok_or("missing document statistics")?;
    assert_eq!(stat.doc_len, 2);
    assert_eq!(stat.term_freq("alpha"), 1);
    assert_eq!(stat.term_freq("missing"), 0);
    assert!(
      right
        .doc_stat(&mut store, doc_id, TimeoutBudget::empty())
        .await?
        .is_none()
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn not_query_streams_the_complement_without_the_universe() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(1032, IndexId::new(32), None))?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    let mut indexed_li = Vec::new();
    for (idx, text) in [(1, "alpha beta"), (2, "beta gamma"), (3, "gamma")].into_iter() {
      let doc_id = insert_text(&gin, &mut txn, &alloc, &handle(idx), text).await?;
      indexed_li.push((doc_id, TsVector::from_text(text, TsConfig::Simple)));
    }
    let query_li = [
      TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
      TsQuery::And(vec![
        TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
        TsQuery::Not(Box::new(TsQuery::lexeme("gamma"))),
      ]),
    ];
    for query in &query_li {
      let mut expected_li: Vec<u64> = indexed_li
        .iter()
        .filter(|(_, vector)| query.matches(vector))
        .map(|(doc_id, _)| *doc_id)
        .collect();
      expected_li.sort_unstable();
      let mut hit_li = search(&gin, &mut txn, query).await?;
      hit_li.sort_unstable();
      assert_eq!(hit_li, expected_li, "streamed complement lost a document");
    }
    // The complement streams document rows, so a tombstoned document must no
    // longer appear even though its posting deltas only mark it dead.
    let removed = delete(&gin, &mut txn, &handle(2)).await?;
    assert!(removed.is_some());
    let hit_li = search(
      &gin,
      &mut txn,
      &TsQuery::Not(Box::new(TsQuery::lexeme("alpha"))),
    )
    .await?;
    assert!(!hit_li.contains(&removed.ok_or("missing removed doc")?));
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn empty_intersection_consumes_every_stacked_operand() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(
      GinConfig::new(1033, IndexId::new(33), None).with_tokenizer(TsConfig::Simple),
    )?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;
    for (idx, text) in [
      (1, "xterm"),
      (2, "aterm"),
      (3, "bterm"),
      (4, "cterm"),
      (5, "dterm"),
    ] {
      insert_text(&gin, &mut txn, &alloc, &handle(idx), text).await?;
    }
    // The three lexemes live in different documents, so their intersection is
    // empty before the last operand is consumed.
    let empty_and = || {
      TsQuery::And(vec![
        TsQuery::lexeme("aterm"),
        TsQuery::lexeme("bterm"),
        TsQuery::lexeme("cterm"),
      ])
    };
    let case_li = [
      (
        TsQuery::And(vec![
          TsQuery::lexeme("xterm"),
          TsQuery::Not(Box::new(empty_and())),
        ]),
        vec![handle(1)],
      ),
      (
        TsQuery::Or(vec![TsQuery::lexeme("dterm"), empty_and()]),
        vec![handle(5)],
      ),
      (
        TsQuery::Phrase {
          left: Box::new(TsQuery::lexeme("dterm")),
          right: Box::new(empty_and()),
          distance: 1,
        },
        Vec::new(),
      ),
    ];
    for (query, expected) in case_li {
      assert_eq!(
        search_handle_li(&gin, &mut txn, &query).await?,
        expected,
        "an empty intersection must not leave operands on the evaluation stack"
      );
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
