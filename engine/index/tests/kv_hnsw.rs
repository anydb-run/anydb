//! TiKV-backed HNSW merge, search and entry-migration tests.

use std::{error, rc::Rc};

use anydb_base::{IndexId, KeyBound, ScopeId, TimeoutBudget, strinc};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric,
  decode_adjacency, decode_vector, encode_adjacency, encode_vector,
};
use anydb_kv::{KeyspaceCodec, KvError, MutationEntry, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn kv_hnsw_scope_isolation_and_vector_wire_roundtrip() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let left = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(3),
      scope_id: Some(ScopeId::new(1)),
    };
    let right = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(3),
      scope_id: Some(ScopeId::new(2)),
    };
    assert_ne!(left.adjacency_key(0, 9)?, right.adjacency_key(0, 9)?);
    assert_ne!(left.tombstone_key(9)?, right.tombstone_key(9)?);
    assert_ne!(left.meta_key()?, right.meta_key()?);
    assert_ne!(left.state_key()?, right.state_key()?);
    let range = left.adjacency_range(0)?;
    let foreign = right.adjacency_key(0, 9)?;
    match (&range.begin, &range.end) {
      (KeyBound::Included(begin), KeyBound::Excluded(end)) => {
        assert!(foreign.as_slice() < begin.as_slice() || foreign.as_slice() >= end.as_slice());
      }
      _ => return Err(Error::CorruptEntry("unexpected adjacency range")),
    }

    let vector = vec![0.125_f32, -0.25, 0.5, 1.0];
    let raw = encode_vector(&vector)?;
    assert_eq!(decode_vector(&raw)?, vector);
    let neighbor_li = vec![1_u64, 2, 3];
    assert_eq!(
      decode_adjacency(&encode_adjacency(&neighbor_li))?,
      neighbor_li
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_index_flush_and_search() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(5),
      scope_id: Some(ScopeId::new(9)),
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 32)?;
    index
      .put_node(1, &[0.0, 0.0, 0.0, 0.0], &[2, 3], TimeoutBudget::empty())
      .await?;
    index
      .put_node(2, &[0.1, 0.0, 0.0, 0.0], &[1], TimeoutBudget::empty())
      .await?;
    index
      .put_node(3, &[9.0, 9.0, 9.0, 9.0], &[1], TimeoutBudget::empty())
      .await?;
    index.enqueue(1, TimeoutBudget::empty()).await?;
    index.enqueue(2, TimeoutBudget::empty()).await?;
    index.enqueue(3, TimeoutBudget::empty()).await?;
    assert_eq!(index.flush_delta(10, TimeoutBudget::empty()).await?, 3);
    assert_eq!(index.delta_len(), 0);

    let found = index
      .search(&[0.0, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|item| item.0), Some(1));
    index.mark_tombstone(2, TimeoutBudget::empty()).await?;
    let found = index
      .search(&[0.1, 0.0, 0.0, 0.0], 2, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == 2));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn kv_hnsw_reject_invalid_layout() -> TestResult {
  assert!(
    KvHnsw {
      phys_table_id: 1,
      index_id: IndexId::new(1),
      scope_id: None,
    }
    .validate()
    .is_err()
  );
  assert!(
    KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(1),
      scope_id: Some(ScopeId::new(0)),
    }
    .validate()
    .is_err()
  );
  Ok(())
}

#[test]
fn batch_put_and_enqueue_becomes_searchable_after_flush() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(12),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 32)?;
    let vectors = [[0.0_f32, 0.0], [0.1, 0.0], [0.2, 0.0]];
    let node_li: Vec<NodeWrite<'_>> = vectors
      .iter()
      .enumerate()
      .map(|(node, vector)| NodeWrite {
        node: node as u64,
        vector,
        neighbor_li: &[],
      })
      .collect();
    let txn_before = cluster.prewrite_call_cnt();
    index
      .put_and_enqueue_batch(&node_li, TimeoutBudget::empty())
      .await?;
    assert_eq!(
      cluster.prewrite_call_cnt() - txn_before,
      1,
      "a batch must commit its vectors and queue rows in one transaction"
    );
    let ts = cluster.tso_one();
    for node in 0..vectors.len() as u64 {
      assert!(
        cluster
          .get_value(&codec.pack_key(&spec.vector_key(node)?), ts)
          .is_some()
      );
      assert!(
        cluster
          .get_value(&codec.pack_key(&spec.delta_key(node)?), ts)
          .is_some()
      );
    }
    assert_eq!(index.delta_len(), 3);
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    assert_eq!(index.delta_len(), 0);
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
fn rewriting_a_node_drops_its_stale_higher_level_adjacency() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(13),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 8)?;
    let warm: Rc<[u64]> = Rc::from(&[7_u64, 8][..]);
    index.upper().insert(1, 5, warm);
    assert!(index.upper().get(1, 5).is_some());
    index
      .put_node(5, &[0.0, 0.0], &[1], TimeoutBudget::empty())
      .await?;
    assert!(
      index.upper().get(1, 5).is_none(),
      "a rewrite must invalidate every stale level of the node"
    );
    assert!(index.upper().get(0, 5).is_some());
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn evicted_cache_still_serves_search_from_the_same_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec);
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(11),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec, VectorMetric::L2, 1)?;
    for node in 0..16_u64 {
      let offset = node as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(32, TimeoutBudget::empty()).await?, 16);
    let found = index
      .search(&[0.05, 0.05], 3, 8, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.len(), 3);
    assert!(found.iter().any(|(id, _)| *id == 5));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

/// Reads the persisted entry point from the mutable state row.
fn state_entry_at(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  spec: &KvHnsw,
  ts: u64,
) -> StateResult<Option<u64>> {
  let key = codec.pack_key(&spec.state_key()?);
  let Some(raw) = cluster.get_value(&key, ts) else {
    return Ok(None);
  };
  if raw.get(13) != Some(&1) {
    return Ok(None);
  }
  let bytes: [u8; 8] = raw
    .get(14..22)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptEntry("state row entry width"))?;
  Ok(Some(u64::from_be_bytes(bytes)))
}

type StateResult<T> = Result<T, Error>;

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
fn hnsw_tombstone_cleanup_removes_rows_and_migrates_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(22),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    for node in 7..11_u64 {
      let offset = (node - 7) as f32 * 0.01;
      index
        .put_node(node, &[offset, offset], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    let ts = cluster.tso_one();
    // The entry is the live node with the highest frozen level, not simply the
    // first inserted node.
    let removed = state_entry_at(&cluster, &codec, &spec, ts)?
      .ok_or(Error::CorruptEntry("missing graph entry"))?;
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.vector_key(removed)?), ts)
        .is_some()
    );

    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.tombstone_key(removed)?), ts)
        .is_some()
    );
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 1);
    let ts = cluster.tso_one();

    let base = spec.base_prefix()?;
    let end = strinc(&base).ok_or(Error::CorruptEntry("scope has no upper bound"))?;
    let packed = codec.pack_range(&base, &end);
    let pair_li = cluster.scan_range(&packed.start, &packed.end, ts, 1_000);
    let node_bytes = KvHnsw::scatter(removed).to_be_bytes();
    let leftover = pair_li.iter().any(|(physical, _)| {
      codec
        .strip_key(physical)
        .is_ok_and(|logical| logical.ends_with(&node_bytes))
    });
    assert!(!leftover, "tombstoned node rows were not cleaned");

    let entry = state_entry_at(&cluster, &codec, &spec, ts)?;
    assert_ne!(entry, Some(removed));
    assert!(entry.is_some(), "entry was not migrated to a live node");

    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(!found.iter().any(|(id, _)| *id == removed));
    assert!(!found.is_empty());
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
    let meta_key = [b"v11V1".as_slice(), &[anydb_index::META_TAG]].concat();
    let raw = cluster
      .get_value(&codec.pack_key(&meta_key), cluster.tso_one())
      .ok_or(Error::CorruptEntry("missing hnsw config row"))?;
    let m_raw: [u8; 4] = raw
      .get(3..7)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::CorruptEntry("config m"))?;
    let ef_raw: [u8; 4] = raw
      .get(7..11)
      .and_then(|slice| slice.try_into().ok())
      .ok_or(Error::CorruptEntry("config ef"))?;
    let m = u32::from_le_bytes(m_raw);
    let ef = u32::from_le_bytes(ef_raw);
    assert_eq!((m, ef), (4, 8));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn tombstone_cleanup_removes_dangling_back_edge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(52),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..4_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    index.flush_delta(16, TimeoutBudget::empty()).await?;
    let removed = 1_u64;
    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    index.flush_delta(16, TimeoutBudget::empty()).await?;
    let ts = cluster.tso_one();
    for node in [0_u64, 2, 3] {
      for level in 0..=4 {
        let key = spec.adjacency_key(level, node)?;
        let Some(raw) = cluster.get_value(&codec.pack_key(&key), ts) else {
          continue;
        };
        let neighbor_li = decode_adjacency(&raw)?;
        assert!(
          !neighbor_li.contains(&removed),
          "dangling back-edge in node {node} level {level}: {neighbor_li:?}"
        );
      }
    }
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn cached_rows_observe_a_cross_instance_tombstone() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(61),
      scope_id: None,
    };
    let mut left = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..4_u64 {
      let offset = node as f32;
      left
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      left.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(left.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    // Warm both read-through caches on the first writer.
    let found = left
      .search(&[0.0, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));

    // A second writer commits the tombstone without merging it yet, so the
    // tombstone row is the only deletion signal visible to the first writer.
    let mut right = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    right.mark_tombstone(1, TimeoutBudget::empty()).await?;
    let found = left
      .search(&[0.0, 0.0], 4, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == 1),
      "a cached node ignored a tombstone committed by another writer"
    );
    assert!(found.iter().any(|(id, _)| *id == 0));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn uncommitted_tombstone_is_invisible_and_leaves_the_queue_unchanged() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(62),
      scope_id: None,
    };
    let mut index = KvHnswIndex::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      spec.clone(),
      VectorMetric::L2,
      16,
    )?;
    for node in 0..3_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::default(),
      TimeoutBudget::empty(),
    )
    .await?;
    index.mark_tombstone_in_txn(&mut txn, 1)?;
    // The caller may still roll back, so the local queue view must not move.
    assert_eq!(index.delta_len(), 0);
    txn.rollback().await?;
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(id, _)| *id == 1));

    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::default(),
      TimeoutBudget::empty(),
    )
    .await?;
    index.mark_tombstone_in_txn(&mut txn, 1)?;
    txn.commit().await?;
    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(
      !found.iter().any(|(id, _)| *id == 1),
      "a committed in-txn tombstone stayed hidden behind the vector cache"
    );
    assert_eq!(index.delta_len(), 0);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn merge_recovers_entry_through_tombstoned_neighbors() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(31),
      scope_id: None,
    };

    // Persist two chains `0 - 1 - 3` and `0 - 2 - 4` by hand. The state entry
    // is 0 and both direct neighbors 1 and 2 are tombstoned, so the live
    // nodes 3 and 4 are only reachable two hops away from the entry.
    let mut mutation_li = Vec::new();
    for node in 0..5_u64 {
      let vector = [node as f32, 0.0];
      mutation_li.push(MutationEntry::put(
        &spec.vector_key(node)?,
        &encode_vector(&vector)?,
      ));
    }
    for (node, neighbor_li) in [
      (0_u64, vec![1_u64, 2]),
      (1, vec![3]),
      (2, vec![4]),
      (3, vec![1]),
      (4, vec![2]),
    ] {
      mutation_li.push(MutationEntry::put(
        &spec.adjacency_key(0, node)?,
        &encode_adjacency(&neighbor_li),
      ));
    }
    for node in 0..3_u64 {
      mutation_li.push(MutationEntry::put(
        &spec.tombstone_key(node)?,
        &1_u64.to_be_bytes(),
      ));
      mutation_li.push(MutationEntry::put(&spec.delta_key(node)?, &[1_u8]));
    }
    let state_key = spec.state_key()?;
    let mut state = vec![2_u8];
    state.extend_from_slice(&0_u32.to_le_bytes());
    state.extend_from_slice(&0_u64.to_be_bytes());
    state.push(1);
    state.extend_from_slice(&0_u64.to_be_bytes());
    mutation_li.push(MutationEntry::put(&state_key, &state));
    commit_mutation_li(&kv, mutation_li, &state_key, TimeoutBudget::empty(), "test").await?;

    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 3);
    let entry = state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?;
    assert!(
      matches!(entry, Some(3) | Some(4)),
      "state entry was not recovered: {entry:?}"
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn entry_overwrite_relinks_and_refreshes_higher_levels() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = KvHnsw {
      phys_table_id: 1024,
      index_id: IndexId::new(14),
      scope_id: None,
    };
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 64)?;
    let entry = (0_u64..100_000)
      .find(|id| KvHnsw::node_level(*id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 2)
      .ok_or(Error::CorruptEntry("no level-2 node id"))?;
    let entry_level = KvHnsw::node_level(entry, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL);
    let mut node_id_li = vec![entry];
    for id in 1_u64.. {
      if node_id_li.len() >= 32 {
        break;
      }
      if id != entry && KvHnsw::node_level(id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) < 2 {
        node_id_li.push(id);
      }
    }
    let old_vector = [0.0_f32, 0.25, 0.0, 0.0];
    let new_vector = [7.0_f32, 0.0, 0.0, 0.0];
    let node_li: Vec<(u64, Vec<f32>)> = node_id_li
      .iter()
      .enumerate()
      .map(|(pos, &node)| {
        let vector = if node == entry {
          old_vector.to_vec()
        } else {
          vec![
            (pos as f32 * 0.5) - 4.0,
            ((pos as f32 * 7.0) % 5.0) - 2.0,
            1.0,
            0.0,
          ]
        };
        (node, vector)
      })
      .collect();
    let write_li: Vec<NodeWrite<'_>> = node_li
      .iter()
      .map(|(node, vector)| NodeWrite {
        node: *node,
        vector,
        neighbor_li: &[],
      })
      .collect();
    let txn_before = cluster.prewrite_call_cnt();
    index.put_and_enqueue_batch(&write_li, budget).await?;
    assert_eq!(cluster.prewrite_call_cnt() - txn_before, 1);
    assert_eq!(index.flush_delta(64, budget).await?, node_li.len());
    assert_eq!(
      state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?,
      Some(entry)
    );
    let ts = cluster.tso_one();
    let old_level0 = decode_adjacency(
      &cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(0, entry)?), ts)
        .ok_or(Error::CorruptEntry("entry lost its level-0 row"))?,
    )?;
    assert!(
      !old_level0.is_empty(),
      "the entry must own level-0 neighbors before the overwrite"
    );

    let rewrite = [NodeWrite {
      node: entry,
      vector: &new_vector,
      neighbor_li: &[],
    }];
    let txn_before = cluster.prewrite_call_cnt();
    index.put_and_enqueue_batch(&rewrite, budget).await?;
    assert_eq!(
      cluster.prewrite_call_cnt() - txn_before,
      1,
      "an entry overwrite is one atomic transaction"
    );
    let ts = cluster.tso_one();
    assert_eq!(
      decode_adjacency(
        &cluster
          .get_value(&codec.pack_key(&spec.adjacency_key(0, entry)?), ts)
          .ok_or(Error::CorruptEntry("entry level-0 row vanished"))?,
      )?,
      old_level0,
      "the write must keep the existing level-0 adjacency for the merge"
    );
    assert_eq!(
      decode_vector(
        &cluster
          .get_value(&codec.pack_key(&spec.vector_key(entry)?), ts)
          .ok_or(Error::CorruptEntry("entry vector row vanished"))?,
      )?,
      new_vector
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&spec.tombstone_key(entry)?), ts)
        .is_none(),
      "an overwrite must leave the node live"
    );
    for layer in 1..=entry_level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let raw = cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(layer_u8, entry)?), ts)
        .ok_or(Error::CorruptEntry("entry upper row vanished"))?;
      let (_, deleted, vector) = KvHnsw::node_row(&raw)?;
      assert!(!deleted);
      let vector = vector.ok_or(Error::CorruptEntry("entry upper row lost vector"))?;
      assert!(
        (vector[0] - new_vector[0]).abs() < 0.1,
        "stale upper-level vector at layer {layer}: {vector:?}"
      );
    }
    let cached = index
      .upper()
      .get(0, entry)
      .ok_or(Error::CorruptEntry("level-0 cache missed"))?;
    assert_eq!(cached.as_ref(), old_level0.as_slice());
    assert!(
      index.upper().get(1, entry).is_none(),
      "an overwrite must drop stale cached upper levels"
    );

    assert_eq!(index.flush_delta(64, budget).await?, 1);
    assert_eq!(
      state_entry_at(&cluster, &codec, &spec, cluster.tso_one())?,
      Some(entry)
    );
    let ts = cluster.tso_one();
    let after_level0 = decode_adjacency(
      &cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(0, entry)?), ts)
        .ok_or(Error::CorruptEntry(
          "entry lost its level-0 row after merge",
        ))?,
    )?;
    assert!(
      !after_level0.is_empty(),
      "the merge must relink the overwritten entry"
    );
    for layer in 1..=entry_level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let raw = cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(layer_u8, entry)?), ts)
        .ok_or(Error::CorruptEntry("entry upper row vanished after merge"))?;
      let (_, _, vector) = KvHnsw::node_row(&raw)?;
      let vector = vector.ok_or(Error::CorruptEntry("entry upper row lost vector"))?;
      assert!((vector[0] - new_vector[0]).abs() < 0.1);
    }
    let found = index.search(&new_vector, 4, 32, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(entry));
    for (node, vector) in &node_li {
      if *node == entry {
        continue;
      }
      let found = index.search(vector, 4, 32, budget).await?;
      assert!(
        found.iter().any(|(id, _)| id == node),
        "node {node} missing from search result {found:?}"
      );
    }

    // The single-node write path keeps the same invariants before and after
    // the merge, so `put_node` followed by `enqueue` also relinks the entry.
    let third_vector = [0.0_f32, 9.0, 0.0, 0.0];
    index.put_node(entry, &third_vector, &[], budget).await?;
    let ts = cluster.tso_one();
    let level0 = decode_adjacency(
      &cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(0, entry)?), ts)
        .ok_or(Error::CorruptEntry(
          "entry lost its level-0 row after put_node",
        ))?,
    )?;
    assert!(
      !level0.is_empty(),
      "put_node must keep the existing level-0 adjacency"
    );
    assert!(index.upper().get(1, entry).is_none());
    for layer in 1..=entry_level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let raw = cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(layer_u8, entry)?), ts)
        .ok_or(Error::CorruptEntry(
          "entry upper row vanished after put_node",
        ))?;
      let (_, _, vector) = KvHnsw::node_row(&raw)?;
      let vector = vector.ok_or(Error::CorruptEntry("entry upper row lost vector"))?;
      assert!((vector[1] - third_vector[1]).abs() < 0.1);
    }
    index.enqueue(entry, budget).await?;
    assert_eq!(index.flush_delta(64, budget).await?, 1);
    let found = index.search(&third_vector, 4, 32, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(entry));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
