//! Tombstone reinsertion, reopen sequence, multilingual handles and prefix isolation.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{gin::ShardedGin, key::GinConfig, store::KvGinStore};
use anydb_index::Handle;
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::{TsConfig, TsQuery, TsVector};
use hio::MockRuntime;

use crate::support::*;

#[test]
fn delete_and_reinsert_apply_tombstones() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(9));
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
  }))?;
  Ok(())
}

#[test]
fn stateless_reopen_continues_the_shared_document_sequence() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(10));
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
  }))?;
  Ok(())
}

#[test]
fn gin_supports_multilingual_prefix_compound_and_tombstone() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(4096, IndexId::new(9)).with_tokenizer(TsConfig::Auto);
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
  }))?;
  Ok(())
}

#[test]
fn gin_search_handle_li_sparse_negative_common_and_prefix_after_compact() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(5114, IndexId::new(11)).with_tokenizer(TsConfig::English);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let mut txn = begin(&cluster).await?;

    let h_neg = Handle::Int(-42);
    let h_sparse = Handle::Int(1_000_000);
    let h_common_8 = Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]);
    let h_text = Handle::Common(b"org-alpha:doc-99".to_vec());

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

    let q_phrase = TsQuery::Phrase(vec![
      (TsQuery::lexeme("quick"), 0),
      (TsQuery::lexeme("brown"), 1),
    ]);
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
  }))?;
  Ok(())
}

#[test]
fn gin_candidate_set_matches_expression_vector_exactly() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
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
      let cluster = MockKvCluster::new();
      let gin = ShardedGin::new(GinConfig::new(5149, IndexId::new(3)).with_tokenizer(cfg))?;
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
  }))?;
  Ok(())
}

#[test]
fn injectable_prefix_isolates_posting_and_report_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let alloc = allocator(&cluster)?;
    let cfg = GinConfig::new(4103, IndexId::new(31));
    let left = ShardedGin::with_prefix(cfg, b"v1V1".as_slice())?;
    let right = ShardedGin::with_prefix(cfg, b"v2V1".as_slice())?;
    let mut txn = begin(&cluster).await?;
    let doc_id = insert_text(&left, &mut txn, &alloc, &handle(1), "alpha beta").await?;
    let lexical = search(&right, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert!(lexical.is_empty(), "logical prefixes must not share rows");
    let hit_li = search(&left, &mut txn, &TsQuery::lexeme("alpha")).await?;
    assert_eq!(hit_li, vec![doc_id]);

    let mut store = KvGinStore::new(&mut txn);
    let doc_len = left
      .doc_len(&mut store, doc_id, TimeoutBudget::empty())
      .await?
      .ok_or("missing inlined document length")?;
    assert_eq!(doc_len, 2);
    assert!(
      right
        .doc_len(&mut store, doc_id, TimeoutBudget::empty())
        .await?
        .is_none(),
      "logical prefixes must not share document rows"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}
