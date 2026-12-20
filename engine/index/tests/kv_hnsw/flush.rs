//! Batch flushing, concurrent writers, conflict retry and prefix isolation.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{Error, KvHnsw, KvHnswIndex, META_TAG, VectorMetric};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::{TestResult, state_entry_at};

#[test]
fn hnsw_flush_merges_in_batches_and_keeps_graph_searchable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(21),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 64)?;
    for node in 0..5_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 2);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 2);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 1);
    assert_eq!(index.flush_delta(2, TimeoutBudget::empty()).await?, 0);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert_eq!(found.first().map(|(id, _)| *id), Some(0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_independent_writers_share_state_without_losing_the_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(23),
      scope_id: None,
    };
    let mut left = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      32,
    )?;
    let mut right = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      32,
    )?;
    left
      .put_node(1, &[0.0, 0.0], &[], TimeoutBudget::empty())
      .await?;
    left.enqueue(1, TimeoutBudget::empty()).await?;
    assert_eq!(left.flush_delta(8, TimeoutBudget::empty()).await?, 1);
    let entry = state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?;
    assert_eq!(entry, Some(1));

    // A second writer persists a vector without touching the mutable state row.
    right
      .put_node(2, &[1.0, 1.0], &[], TimeoutBudget::empty())
      .await?;
    assert_eq!(
      state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?,
      entry
    );
    right.enqueue(2, TimeoutBudget::empty()).await?;
    assert_eq!(right.flush_delta(8, TimeoutBudget::empty()).await?, 1);

    let found = right
      .search(&[0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));
    assert!(found.iter().any(|(id, _)| *id == 2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn hnsw_flush_conflict_keeps_the_queue_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(24),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    for node in 0..2_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    cluster.inject_prewrite_conflict();
    let err = index.flush_delta(8, TimeoutBudget::empty()).await;
    assert!(matches!(err, Err(Error::Kv(KvError::Conflict))));

    // The conflict rolled the batch back, so the queue still drains on retry.
    assert_eq!(index.flush_delta(8, TimeoutBudget::empty()).await?, 2);
    let found = index
      .search(&[0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 2);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn injectable_prefix_isolates_row_and_applies_build_params() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(51),
      scope_id: None,
    };
    let mut left = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?
    .with_logical_prefix(b"v11V1".as_slice())?
    .with_hnsw_params(4, 8);
    let right = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?
    .with_logical_prefix(b"v22V1".as_slice())?;
    assert_eq!(left.logical_prefix(), b"v11V1");
    left
      .put_node(1, &[0.0, 0.0], &[], TimeoutBudget::empty())
      .await?;
    left.enqueue(1, TimeoutBudget::empty()).await?;
    assert_eq!(left.flush_delta(8, TimeoutBudget::empty()).await?, 1);

    // The other logical keyspace never sees the row.
    let found = right
      .search(&[0.0, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.is_empty());

    // The custom `M` / `EF_CONSTRUCTION` reach the immutable configuration.
    let meta_key = [b"v11V1".as_slice(), &[META_TAG]].concat();
    let raw = cluster
      .get_value(&codec.pack_key(&meta_key), cluster.tso_one())
      .ok_or(Error::CorruptEntry("missing hnsw config row"))?;
    let m_raw: [u8; 4] = raw
      .get(2..6)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::CorruptEntry("config m"))?;
    let ef_raw: [u8; 4] = raw
      .get(6..10)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::CorruptEntry("config ef"))?;
    let m = u32::from_le_bytes(m_raw);
    let ef = u32::from_le_bytes(ef_raw);
    assert_eq!((m, ef), (4, 8));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
