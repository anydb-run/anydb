//! TiKV-backed HNSW merge, search and entry-migration tests.

use std::{error, rc::Rc};

use anydb_base::{IndexId, KeyBound, ScopeId, TimeoutBudget};
use anydb_index::{
  Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric, decode_adjacency, decode_vector,
  encode_adjacency, encode_vector,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

mod entry_relink;
mod flush;
mod tombstone;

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
