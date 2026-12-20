//! Entry overwrite relinking and upper-level refresh tests.

use anydb_base::{IndexId, TimeoutBudget};
use anydb_index::{
  DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, NodeWrite, VectorMetric,
  decode_adjacency, decode_vector, encode_adjacency,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::{TestResult, state_entry_at};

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
      let neighbor_li = decode_adjacency(&raw)?;
      assert_eq!(
        raw,
        encode_adjacency(&neighbor_li),
        "upper-level row at layer {layer} must store adjacency only"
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
      let neighbor_li = decode_adjacency(&raw)?;
      assert_eq!(
        raw,
        encode_adjacency(&neighbor_li),
        "merged upper-level row at layer {layer} must store adjacency only"
      );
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
      let neighbor_li = decode_adjacency(&raw)?;
      assert_eq!(
        raw,
        encode_adjacency(&neighbor_li),
        "put_node upper-level row at layer {layer} must store adjacency only"
      );
    }
    index.enqueue(entry, budget).await?;
    assert_eq!(index.flush_delta(64, budget).await?, 1);
    let found = index.search(&third_vector, 4, 32, budget).await?;
    assert_eq!(found.first().map(|(id, _)| *id), Some(entry));
    Ok::<(), Error>(())
  })?;
  Ok(())
}
