//! Corrupt GIN keys must abort the read and compaction paths.

use anydb_base::TimeoutBudget;
use anydb_fts::{
  error::Error as GinError,
  gin::ShardedGin,
  store::{GinStore, KvGinStore},
};
use anydb_mock_kv::spi::MockKvCluster;
use fts_kernel::TsQuery;
use hio::MockRuntime;

use crate::support::{TestError, allocator, begin, gin, handle, write};

/// Commits one raw key/value pair outside the GIN writer.
async fn put_key(cluster: &MockKvCluster, key: Vec<u8>, value: Vec<u8>) -> Result<(), TestError> {
  let mut txn = begin(cluster).await?;
  {
    let mut store = KvGinStore::new(&mut txn);
    store.put(&key, &value, TimeoutBudget::empty()).await?;
  }
  txn.commit().await?;
  Ok(())
}

/// Builds one delta key inside a lexeme's exact range that no valid key can
/// complete: the fixed generation, shard and offset suffix is truncated.
fn corrupt_delta_key(gin: &ShardedGin) -> Vec<u8> {
  let mut key = gin.key().delta_lexeme_span("alpha").begin;
  key.extend_from_slice(&[0, 0, 0, 0, 1]);
  key
}

#[test]
fn lexeme_query_rejects_a_corrupt_delta_key() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(41)?;
    let key = corrupt_delta_key(&gin);
    put_key(&cluster, key, vec![1]).await?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .lexeme_doc_set(&mut store, "alpha", TimeoutBudget::empty())
      .await
      .expect_err("a truncated delta key must not be skipped");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn lexeme_query_rejects_a_corrupt_chunk_key() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(42)?;
    let key = gin.key().chunk_lexeme_prefix("alpha");
    put_key(&cluster, key, Vec::new()).await?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .lexeme_doc_set(&mut store, "alpha", TimeoutBudget::empty())
      .await
      .expect_err("a truncated chunk key must not be skipped");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn prefix_query_rejects_a_corrupt_delta_key() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(43)?;
    let key = corrupt_delta_key(&gin);
    put_key(&cluster, key, vec![1]).await?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .prefix_doc_set(&mut store, "a", TimeoutBudget::empty())
      .await
      .expect_err("a truncated delta key must not end the merge early");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn document_scan_rejects_a_corrupt_handle_key() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(44)?;
    let mut key = gin.key().doc_prefix();
    key.extend_from_slice(&[1, 2, 3]);
    put_key(&cluster, key, Vec::new()).await?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .all_doc_set(&mut store, TimeoutBudget::empty())
      .await
      .expect_err("a short document row key must not be skipped");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn handle_resolution_rejects_a_missing_document_row() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(45)?;
    let alloc = allocator(&cluster)?;
    let doc = {
      let mut txn = begin(&cluster).await?;
      let mut store = KvGinStore::new(&mut txn);
      let doc = gin
        .insert_text(&mut store, &alloc, write(), &handle(1), "alpha")
        .await?;
      // Drop the document row while the posting delta still refers to it.
      store
        .delete(&gin.key().doc_key(doc), TimeoutBudget::empty())
        .await?;
      txn.commit().await?;
      doc
    };
    assert_eq!(doc, 1);
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .search_handle_li(
        &mut store,
        &TsQuery::lexeme("alpha"),
        TimeoutBudget::empty(),
      )
      .await
      .expect_err("a posting without a document row is inconsistent");
    assert!(matches!(err, GinError::CorruptRow(_)));
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn compaction_keeps_a_corrupt_delta_row_and_reports_it() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = gin(46)?;
    let key = corrupt_delta_key(&gin);
    put_key(&cluster, key.clone(), vec![1]).await?;
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let err = gin
      .compact_page_li(&mut store, u64::MAX, 4, None, TimeoutBudget::empty())
      .await
      .expect_err("compaction must not drop a corrupt delta row");
    assert!(matches!(err, GinError::CorruptRow(_)));
    assert_eq!(
      store.get(&key, TimeoutBudget::empty()).await?.as_deref(),
      Some(&[1u8][..]),
      "the corrupt row must stay visible for repair"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn exact_term_rejects_embedded_separator_and_bad_escape() -> Result<(), TestError> {
  let gin = gin(97)?;
  let space = gin.key();
  for extra in [&[1u8][..], &[0], &[0, 4]] {
    let mut chunk = space.chunk_key("alpha", 0)?;
    let mut delta = space.delta_key(0, "alpha", 0, 0)?;
    let pos = chunk.len() - 6;
    chunk.splice(pos..pos, extra.iter().copied());
    let pos = delta.len() - 14;
    delta.splice(pos..pos, extra.iter().copied());
    assert!(space.parse_chunk_key(&chunk).is_none());
    assert!(matches!(
      space.parse_delta(&delta),
      Err(GinError::CorruptRow(_))
    ));
  }
  // Embedded terminator (`00 00`), truncated escape (`00`), or invalid escape
  // (`00 04`) inside the encoded lexeme must also be rejected.
  for bad in [&[0u8, 0][..], &[0], &[0, 4]] {
    let mut chunk = space.chunk_key("alpha", 0)?;
    let mut delta = space.delta_key(0, "alpha", 0, 0)?;
    let chunk_mid = chunk.len() - 6 - 3;
    chunk.splice(chunk_mid..chunk_mid, bad.iter().copied());
    let delta_mid = delta.len() - 14 - 3;
    delta.splice(delta_mid..delta_mid, bad.iter().copied());
    assert!(space.parse_chunk_key(&chunk).is_none());
    assert!(matches!(
      space.parse_delta(&delta),
      Err(GinError::CorruptRow(_))
    ));
  }
  Ok(())
}

#[test]
fn ordkey_lexeme_encoding_preserves_order_and_prefix_bounds() -> Result<(), TestError> {
  let gin = gin(98)?;
  let space = gin.key();
  let ordered = ["aa", "aa\0", "aa\0b", "aa\u{1}", "aab"];
  let chunk_keys: Vec<Vec<u8>> = ordered
    .iter()
    .map(|term| space.chunk_key(term, 0))
    .collect::<Result<_, _>>()?;
  let delta_keys: Vec<Vec<u8>> = ordered
    .iter()
    .map(|term| space.delta_key(1, term, 0, 0))
    .collect::<Result<_, _>>()?;
  for pair in chunk_keys.windows(2) {
    assert!(pair[0] < pair[1], "chunk keys must preserve lexeme order");
  }
  for pair in delta_keys.windows(2) {
    assert!(pair[0] < pair[1], "delta keys must preserve lexeme order");
  }
  let span_aa0 = space.chunk_prefix_span("aa\0");
  assert!(chunk_keys[0] < span_aa0.begin);
  assert!(
    chunk_keys[1] >= span_aa0.begin && span_aa0.end.as_ref().is_some_and(|e| chunk_keys[1] < *e)
  );
  assert!(
    chunk_keys[2] >= span_aa0.begin && span_aa0.end.as_ref().is_some_and(|e| chunk_keys[2] < *e)
  );
  assert!(span_aa0.end.as_ref().is_some_and(|e| chunk_keys[3] >= *e));
  Ok(())
}
