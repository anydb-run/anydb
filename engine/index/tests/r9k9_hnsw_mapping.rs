//! HNSW mapping atomicity, monotonic node allocation and ghost-node regression tests.

use std::error;

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::commit_mutation_li;
use anydb_index::{
  Error, HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, NodeWrite, REVERSE_TAG, VectorMetric,
  hnsw_node_id,
};
use anydb_kv::MutationEntry;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 1024,
    index_id: IndexId::new(index_id),
    scope_id: None,
  }
}

/// Candidate count of the retired bounded probe, for collision testing.
const RETIRED_PROBE_MAX: u64 = 32;

/// Reproduces one retired probe candidate locally.
fn retired_probe_node_id(handle: &Handle, salt: u64) -> u64 {
  let base = hnsw_node_id(handle);
  if salt == 0 {
    return base;
  }
  let mut seed = [0_u8; 16];
  seed[..8].copy_from_slice(&base.to_be_bytes());
  seed[8..].copy_from_slice(&salt.to_be_bytes());
  ihash::hash64(&seed)
}

fn handle_key(spec: &KvHnsw, node: u64) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(HANDLE_TAG);
  key.extend_from_slice(&KvHnsw::scatter(node).to_be_bytes());
  Ok(key)
}

fn reverse_key(spec: &KvHnsw, handle: &Handle) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  key.push(1);
  key.extend_from_slice(&handle.encode_handle());
  Ok(key)
}

/// Persists one mapping pair as an earlier writer would have left it.
async fn seed_mapping(
  index: &KvHnswIndex<MockTiKvClient>,
  node: u64,
  handle: &Handle,
  budget: TimeoutBudget,
) -> Result<(), Error> {
  let spec = index.spec();
  let raw = handle.encode_handle();
  let space = match handle {
    Handle::Int(_) => 0_u8,
    Handle::Common(_) => 1_u8,
  };
  let forward_key = handle_key(spec, node)?;
  let mut reverse_key = spec.base_prefix()?;
  reverse_key.push(REVERSE_TAG);
  reverse_key.push(space);
  reverse_key.extend_from_slice(&raw);
  let mut value = vec![space];
  value.extend_from_slice(&raw);
  let primary = forward_key.clone();
  let kv = index.backend().clone();
  commit_mutation_li(
    &kv,
    vec![
      MutationEntry::put(&forward_key, &value),
      MutationEntry::put(&reverse_key, &node.to_be_bytes()),
    ],
    &primary,
    budget,
    "test",
  )
  .await?;
  Ok(())
}

#[test]
fn r9k9_bind_stages_mapping_until_atomic_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9101);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x41]);
    let handle_raw = handle.encode_handle();

    let node = index.bind_node(&handle, budget).await?;
    assert_eq!(index.node_of_handle(&handle, budget).await?, None);
    assert_eq!(index.handle_of_node(node, budget).await?, None);
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&handle_key(&spec, node)?), ts)
        .is_none(),
      "bind alone must not persist its forward mapping row"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&reverse_key(&spec, &handle)?), ts)
        .is_none(),
      "bind alone must not persist its reverse mapping row"
    );

    let vector = [0.0_f32, 0.0];
    let write = [NodeWrite {
      node,
      vector: &vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write, budget).await?;
    let ts = cluster.tso_one();
    assert_eq!(
      index.handle_of_node(node, budget).await?.as_deref(),
      Some(handle_raw.as_slice())
    );
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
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
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9_concurrent_cleanup_and_rebind_has_no_ghost_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let spec = spec(9102);
    let mut index = KvHnswIndex::new(kv, spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x42]);
    let old_vector = [0.0_f32, 0.0];

    let node = index.bind_node(&handle, budget).await?;
    let write = [NodeWrite {
      node,
      vector: &old_vector,
      neighbor_li: &[],
    }];
    index.put_and_enqueue_batch(&write, budget).await?;
    while index.flush_delta(16, budget).await? > 0 {}

    index.mark_tombstone(node, budget).await?;
    // The reinsert reads the reverse mapping before the merge cleans it, so it
    // holds the old node id while the merge deletes the mapping pair.
    assert_eq!(index.bind_node(&handle, budget).await?, node);
    assert_eq!(index.flush_delta(16, budget).await?, 1);
    assert_eq!(index.node_of_handle(&handle, budget).await?, None);
    assert_eq!(index.handle_of_node(node, budget).await?, None);

    let new_vector = [3.0_f32, 4.0];
    let write = [NodeWrite {
      node,
      vector: &new_vector,
      neighbor_li: &[],
    }];
    let txn_before = cluster.prewrite_call_cnt();
    index.put_and_enqueue_batch(&write, budget).await?;
    assert_eq!(
      cluster.prewrite_call_cnt() - txn_before,
      1,
      "mapping, vector and delta must commit in one transaction"
    );
    let ts = cluster.tso_one();
    assert!(
      cluster
        .get_value(&codec.pack_key(&handle_key(&spec, node)?), ts)
        .is_some(),
      "the reinsert did not restore its forward mapping"
    );
    assert!(
      cluster
        .get_value(&codec.pack_key(&reverse_key(&spec, &handle)?), ts)
        .is_some()
    );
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

    while index.flush_delta(16, budget).await? > 0 {}
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
    assert_eq!(
      index.handle_of_node(node, budget).await?,
      Some(handle.encode_handle())
    );
    let found = index.search(&new_vector, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(item, _)| *item), Some(node));
    Ok::<(), Error>(())
  })?;
  Ok(())
}

#[test]
fn r9k9_monotonic_autoid_replaces_bounded_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = MockTiKvClient::new(cluster, codec);
    let mut index = KvHnswIndex::new(kv, spec(9103), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x43]);
    // Occupy every candidate the old bounded probe would have tried.
    for salt in 0..RETIRED_PROBE_MAX {
      let node = retired_probe_node_id(&handle, salt);
      seed_mapping(&index, node, &Handle::Int(node as i64), budget).await?;
    }
    let first = index.bind_node(&handle, budget).await?;
    assert!(
      !(0..RETIRED_PROBE_MAX).any(|salt| retired_probe_node_id(&handle, salt) == first),
      "the bound node reused one of the occupied retired probe candidates"
    );
    let other = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x44]);
    let second = index.bind_node(&other, budget).await?;
    assert!(
      second > first,
      "common-handle node allocation must be monotonic: {first} then {second}"
    );
    Ok::<(), Error>(())
  })?;
  Ok(())
}
