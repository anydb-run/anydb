//! HNSW incoming-edge cleanup and in-transaction multi-level updates.

use std::error;

use anydb_base::{IndexId, TimeoutBudget, strinc};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  ADJACENCY_TAG, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL, Error, KvHnsw, KvHnswIndex, VectorMetric,
  decode_adjacency, encode_adjacency,
};
use anydb_kv::{MutationEntry, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
    scope_id: None,
  }
}

async fn flush_all(index: &mut KvHnswIndex<MockTiKvClient>) -> Result<(), Error> {
  while index.flush_delta(256, TimeoutBudget::empty()).await? != 0 {}
  Ok(())
}

#[test]
fn r9k9b_cleanup_removes_asymmetric_incoming_edge() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9201);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 32)?;
    for node in 0..4_u64 {
      let offset = node as f32;
      index
        .put_node(node, &[offset, 0.0], &[], TimeoutBudget::empty())
        .await?;
      index.enqueue(node, TimeoutBudget::empty()).await?;
    }
    flush_all(&mut index).await?;

    // Make node 1 report no neighbors while node 2 still points at it, so the
    // deleted node's own outgoing list never reveals the incoming edge.
    let removed = 1_u64;
    let primary = spec.adjacency_key(0, 2)?;
    commit_mutation_li(
      &kv,
      vec![
        MutationEntry::put(
          &spec.adjacency_key(0, removed)?,
          &anydb_index::encode_adjacency(&[]),
        ),
        MutationEntry::put(&primary, &anydb_index::encode_adjacency(&[0, removed])),
      ],
      &primary,
      TimeoutBudget::empty(),
      "test",
    )
    .await?;

    index
      .mark_tombstone(removed, TimeoutBudget::empty())
      .await?;
    flush_all(&mut index).await?;

    let ts = cluster.tso_one();
    let base = spec.base_prefix()?;
    let end = strinc(&base).ok_or(Error::CorruptEntry("scope has no upper bound"))?;
    let packed = codec.pack_range(&base, &end);
    for (physical, raw) in cluster.scan_range(&packed.start, &packed.end, ts, 10_000) {
      let logical = codec.strip_key(&physical)?;
      if logical.len() != base.len() + 1 + 1 + 8 || logical.get(base.len()) != Some(&ADJACENCY_TAG)
      {
        continue;
      }
      let neighbor_li = decode_adjacency(&raw)?;
      assert!(
        !neighbor_li.contains(&removed),
        "dangling incoming edge after cleanup: {logical:?} -> {neighbor_li:?}"
      );
    }
    let survivor = cluster
      .get_value(&codec.pack_key(&spec.adjacency_key(0, 2)?), ts)
      .ok_or(Error::CorruptEntry("survivor adjacency row vanished"))?;
    assert_eq!(decode_adjacency(&survivor)?, vec![0_u64]);
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9b_put_node_in_txn_refreshes_all_levels() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9202);
    let budget = TimeoutBudget::empty();
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 32)?;
    let target = (100_u64..100_000)
      .find(|id| KvHnsw::node_level(*id, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL) >= 2)
      .ok_or(Error::CorruptEntry("no level-2 node id"))?;
    let level = KvHnsw::node_level(target, DEFAULT_HNSW_M, DEFAULT_HNSW_MAX_LEVEL);

    for node in 0..4_u64 {
      let offset = node as f32;
      index.put_node(node, &[offset, 0.0], &[], budget).await?;
      index.enqueue(node, budget).await?;
    }
    index.put_node(target, &[4.0, 0.0], &[], budget).await?;
    index.enqueue(target, budget).await?;
    flush_all(&mut index).await?;

    // Install sentinel neighbor lists on every level of the target.
    let mut sentinel_li = Vec::with_capacity(level + 1);
    let mut mutation_li = Vec::with_capacity(level + 1);
    for layer in 0..=level {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let neighbor_li = vec![layer as u64, 10 + layer as u64];
      mutation_li.push(MutationEntry::put(
        &spec.adjacency_key(layer_u8, target)?,
        &encode_adjacency(&neighbor_li),
      ));
      sentinel_li.push(neighbor_li);
    }
    let primary = spec.adjacency_key(0, target)?;
    let kv = index.backend().clone();
    commit_mutation_li(&kv, mutation_li, &primary, budget, "test").await?;

    let new_vector = [0.5_f32, -0.25];
    let mut txn = begin_mock(cluster.clone(), codec.clone(), TxnCfg::default(), budget).await?;
    index
      .put_node_in_txn(&mut txn, target, &new_vector, &[], budget)
      .await?;
    txn.commit().await?;
    let ts = cluster.tso_one();
    for (layer, sentinel) in sentinel_li.iter().enumerate() {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let raw = cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(layer_u8, target)?), ts)
        .ok_or(Error::CorruptEntry("updated upper row vanished"))?;
      let neighbor_li = decode_adjacency(&raw)?;
      assert_eq!(
        neighbor_li, *sentinel,
        "level {layer} adjacency changed on a rewrite"
      );
      assert_eq!(raw, encode_adjacency(&neighbor_li));
    }

    // An explicit level-0 list replaces level 0 while upper levels are kept.
    let explicit = [1_u64, 2, 2];
    let newer_vector = [-0.5_f32, 0.75];
    let mut txn = begin_mock(cluster.clone(), codec.clone(), TxnCfg::default(), budget).await?;
    index
      .put_node_in_txn(&mut txn, target, &newer_vector, &explicit, budget)
      .await?;
    txn.commit().await?;
    let ts = cluster.tso_one();
    let raw = cluster
      .get_value(&codec.pack_key(&spec.adjacency_key(0, target)?), ts)
      .ok_or(Error::CorruptEntry("level-0 row vanished"))?;
    let level0 = decode_adjacency(&raw)?;
    assert_eq!(level0, vec![1_u64, 2]);
    assert_eq!(raw, encode_adjacency(&level0));
    for (layer, sentinel) in sentinel_li.iter().enumerate().skip(1) {
      let layer_u8 = u8::try_from(layer).map_err(|_| Error::IdOverflow)?;
      let raw = cluster
        .get_value(&codec.pack_key(&spec.adjacency_key(layer_u8, target)?), ts)
        .ok_or(Error::CorruptEntry(
          "upper row vanished on neighbor rewrite",
        ))?;
      let neighbor_li = decode_adjacency(&raw)?;
      assert_eq!(neighbor_li, *sentinel);
      assert_eq!(raw, encode_adjacency(&neighbor_li));
    }
    Ok::<(), Error>(())
  })?;
  Ok(())
}
