//! Vector index guards: collision-free node binding, quantization safety, a
//! live graph entry after tombstone cleanup and global-value frame handling.

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, commit_mutation_li};
use anydb_index::{
  ADJACENCY_TAG, DELTA_TAG, Error, HANDLE_TAG, Handle, KvHnsw, KvHnswIndex, NodeWrite, REVERSE_TAG,
  VectorMetric, encode_node_layers, encode_vector,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

fn spec(index_id: u64) -> KvHnsw {
  KvHnsw {
    phys_table_id: 4096,
    index_id: IndexId::new(index_id),
  }
}

/// Persists one mapping pair as an earlier writer would have left it.
async fn seed_mapping(
  index: &KvHnswIndex<ScopedMemKvStore>,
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
  let mut handle_key = spec.base_prefix()?;
  handle_key.push(HANDLE_TAG);
  handle_key.extend_from_slice(&node.to_be_bytes());
  let mut reverse_key = spec.base_prefix()?;
  reverse_key.push(REVERSE_TAG);
  reverse_key.push(space);
  reverse_key.extend_from_slice(&raw);
  let mut value = vec![space];
  value.extend_from_slice(&raw);
  let kv = index.backend().clone();
  commit_mutation_li(
    &kv,
    vec![
      CatalogMutation::put(&handle_key, &value),
      CatalogMutation::put(&reverse_key, &node.to_be_bytes()),
    ],
    budget,
  )
  .await?;
  Ok(())
}

/// Candidate count of the retired bounded probe, for collision testing.
const RETIRED_PROBE_MAX: u64 = 32;

/// Reproduces one retired probe candidate locally.
fn retired_probe_node_id(handle: &Handle, salt: u64) -> u64 {
  let base = match handle {
    Handle::Int(v) => v.cast_unsigned(),
    Handle::Common(raw) => ihash::hash64(raw),
  };
  if salt == 0 {
    return base;
  }
  ihash::hash64(&[base.to_be_bytes(), salt.to_be_bytes()].concat())
}

/// Reads the persisted entry point of one graph.
async fn state_entry(kv: &ScopedMemKvStore, spec: &KvHnsw) -> Result<Option<u64>, Error> {
  let Some(raw) = kv.get(&spec.state_key()?, None, None).await? else {
    return Ok(None);
  };
  let flags = raw.first().copied().unwrap_or(0);
  if (flags & 0x01) == 0 {
    return Ok(None);
  }
  let bytes: [u8; 8] = raw
    .get(5..13)
    .and_then(|slice| slice.try_into().ok())
    .ok_or(Error::CorruptEntry("state row entry width"))?;
  Ok(Some(u64::from_le_bytes(bytes)))
}

/// Writes one state row that names `entry` at level zero.
fn state_row(entry: u64) -> Vec<u8> {
  let mut state = vec![1_u8];
  state.extend_from_slice(&0_u32.to_le_bytes());
  state.extend_from_slice(&entry.to_le_bytes());
  state.extend_from_slice(&0_u64.to_le_bytes());
  state.extend_from_slice(&0_u64.to_le_bytes());
  state
}

/// Builds one reverse-mapping row key for a common handle.
fn reverse_key(spec: &KvHnsw, handle: &Handle) -> Result<Vec<u8>, Error> {
  let mut key = spec.base_prefix()?;
  key.push(REVERSE_TAG);
  // Space byte of a common handle, matching the persisted mapping layout.
  key.push(1);
  key.extend_from_slice(&handle.encode_handle());
  Ok(key)
}

#[test]
fn common_handle_binding_never_steals_another_row_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(51), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle_a = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 1]);
    let handle_b = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 2]);

    // Pin handle A on the hash hint handle B would derive, which is exactly the
    // collision a bare 64-bit hash produces for two real rows.
    let hint_b = retired_probe_node_id(&handle_b, 0);
    seed_mapping(&index, hint_b, &handle_a, budget).await?;

    let node_b = index.bind_node(&handle_b, budget).await?;
    assert_ne!(node_b, hint_b, "the colliding hint was reused");
    index.put_node(node_b, &[0.0, 0.0], &[], budget).await?;
    assert_eq!(
      index.handle_of_node(node_b, budget).await?,
      Some(handle_b.encode_handle())
    );
    assert_eq!(index.node_of_handle(&handle_b, budget).await?, Some(node_b));
    // The pinned mapping of handle A is untouched.
    assert_eq!(
      index.handle_of_node(hint_b, budget).await?,
      Some(handle_a.encode_handle())
    );
    // Binding is idempotent, so an update or delete of the same row reaches the
    // same graph node across restarts.
    assert_eq!(index.bind_node(&handle_b, budget).await?, node_b);
    // An integer handle keeps its primary-key bit pattern.
    assert_eq!(index.bind_node(&Handle::Int(42), budget).await?, 42);

    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn integer_and_common_handle_space_never_alias_one_node() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(54), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let int_handle = Handle::Int(7);
    // A single-column integer common handle uses exactly the same comparable
    // bytes as an integer handle, so only the recorded space keeps the two
    // identities apart.
    let common_handle = Handle::Common(int_handle.encode_handle());
    assert_eq!(index.bind_node(&int_handle, budget).await?, 7);
    let common_node = index.bind_node(&common_handle, budget).await?;
    assert_ne!(
      common_node, 7,
      "the integer node was reused for a common row"
    );
    index.put_node(7, &[0.0, 0.0], &[], budget).await?;
    index
      .put_node(common_node, &[0.0, 0.0], &[], budget)
      .await?;
    assert_eq!(index.node_of_handle(&int_handle, budget).await?, Some(7));
    assert_eq!(
      index.node_of_handle(&common_handle, budget).await?,
      Some(common_node)
    );
    assert_eq!(
      index.handle_of_node(7, budget).await?,
      Some(int_handle.encode_handle())
    );
    assert_eq!(
      index.handle_of_node(common_node, budget).await?,
      Some(int_handle.encode_handle())
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn common_binding_skips_a_node_claimed_by_an_integer_handle() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(55), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 9]);
    let occupied = retired_probe_node_id(&handle, 0);
    // An integer handle owns its primary-key bit pattern forever, so the common
    // handle must receive a different monotonic node.
    seed_mapping(&index, occupied, &Handle::Int(occupied as i64), budget).await?;
    let node = index.bind_node(&handle, budget).await?;
    assert_ne!(node, occupied);
    index.put_node(node, &[0.0, 0.0], &[], budget).await?;
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn occupied_retired_probe_candidates_do_not_exhaust_monotonic_binding() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let mut index = KvHnswIndex::new(kv, spec(56), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 11]);
    for salt in 0..RETIRED_PROBE_MAX {
      let node = retired_probe_node_id(&handle, salt);
      seed_mapping(&index, node, &Handle::Int(node as i64), budget).await?;
    }
    let node = index.bind_node(&handle, budget).await?;
    assert!(
      !(0..RETIRED_PROBE_MAX).any(|salt| retired_probe_node_id(&handle, salt) == node),
      "the monotonic node reused an occupied retired probe candidate"
    );
    index.put_node(node, &[0.0, 0.0], &[], budget).await?;
    assert_eq!(index.node_of_handle(&handle, budget).await?, Some(node));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn bind_repairs_a_half_written_pair_and_rejects_a_foreign_forward_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(57);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    let handle_a = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x21]);
    let handle_b = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x22]);
    let handle_c = Handle::Common(vec![0x80, 0, 0, 0, 0, 0, 0, 0x23]);
    seed_mapping(&index, 7, &handle_a, budget).await?;

    // A reverse row that names node 7 while node 7 already belongs to handle A
    // is a genuine conflict and must not be overwritten.
    let key_b = reverse_key(&spec, &handle_b)?;
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&key_b, &7_u64.to_be_bytes())],
      budget,
    )
    .await?;
    let err = index
      .bind_node(&handle_b, budget)
      .await
      .expect_err("a foreign forward row was accepted");
    assert!(matches!(err, Error::NodeCollision));

    // A reverse row without a forward row is a half-written pair: the reverse
    // row is authoritative, so the bind repairs the node instead of allocating
    // a second one.
    let key_c = reverse_key(&spec, &handle_c)?;
    commit_mutation_li(
      &kv,
      vec![CatalogMutation::put(&key_c, &8_u64.to_be_bytes())],
      budget,
    )
    .await?;
    assert_eq!(index.bind_node(&handle_c, budget).await?, 8);
    index.put_node(8, &[0.0, 0.0], &[], budget).await?;
    assert_eq!(
      index.handle_of_node(8, budget).await?,
      Some(handle_c.encode_handle())
    );
    assert_eq!(index.node_of_handle(&handle_c, budget).await?, Some(8));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn tiny_nonzero_vector_stays_searchable() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let tiny = [1.0e-44_f32, -2.0e-44, 0.0];
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(52);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();

    // A non-finite element is rejected before anything reaches storage.
    let err = index
      .put_node(9, &[f32::NAN, 1.0], &[], budget)
      .await
      .expect_err("a non-finite vector must be rejected");
    assert!(matches!(err, Error::InvalidVector));
    assert!(
      kv.get(&spec.vector_key(9)?, None, None).await?.is_none(),
      "rejected vector was persisted"
    );

    // A tiny but finite vector is still persisted and searchable end to end.
    index.put_node(7, &tiny, &[], budget).await?;
    index.enqueue(7, budget).await?;
    while index.flush_delta(8, budget).await? > 0 {}
    let found = index.search(&tiny, 1, 8, budget).await?;
    assert_eq!(found.first().map(|(node, _)| *node), Some(7));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn flush_delta_promotes_a_live_pending_node_without_an_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(59);
    // The persisted entry is the only node and already tombstoned, so migrating
    // it resolves to nothing. The single live pending node must become the new
    // entry; without that promotion the state row would be cleared and every
    // search would return no row.
    let state_key = spec.state_key()?;
    let mutation_li = vec![
      CatalogMutation::put(&spec.vector_key(5)?, &encode_vector(&[0.0, 0.0])?),
      CatalogMutation::put(&spec.adjacency_key(0)?, &encode_node_layers(true, &[])?),
      CatalogMutation::put(&spec.delta_key(0)?, &[1_u8]),
      CatalogMutation::put(&spec.delta_key(5)?, &[1_u8]),
      CatalogMutation::put(&state_key, &state_row(0)),
    ];
    commit_mutation_li(&kv, mutation_li, TimeoutBudget::empty()).await?;

    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 2);
    assert_eq!(state_entry(&kv, &spec).await?, Some(5));
    assert!(
      kv.get(&spec.delta_key(0)?, None, None).await?.is_none(),
      "the cleaned tombstone kept its queue row"
    );
    assert!(
      kv.get(&spec.delta_key(5)?, None, None).await?.is_none(),
      "the live node kept its queue row"
    );
    let found = index
      .search(&[0.0, 0.0], 1, 4, TimeoutBudget::empty())
      .await?;
    assert_eq!(found.first().map(|(node, _)| *node), Some(5));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn flush_delta_migrates_a_tombstoned_entry_two_hops_away() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(53);

    // Two chains `0 - 1 - 3` and `0 - 2 - 4`. The entry is 0 and both direct
    // neighbors are tombstoned, so 0 has to migrate two hops away while the
    // same batch also merges the fresh node 5.
    let mut mutation_li = Vec::new();
    for node in 0..6_u64 {
      let vector = [node as f32, 0.0];
      mutation_li.push(CatalogMutation::put(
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
      mutation_li.push(CatalogMutation::put(
        &spec.adjacency_key(node)?,
        &encode_node_layers(node < 3, &[&neighbor_li])?,
      ));
    }
    for node in 0..3_u64 {
      mutation_li.push(CatalogMutation::put(&spec.delta_key(node)?, &[1_u8]));
    }
    mutation_li.push(CatalogMutation::put(&spec.delta_key(5)?, &[1_u8]));
    let state_key = spec.state_key()?;
    mutation_li.push(CatalogMutation::put(&state_key, &state_row(0)));
    commit_mutation_li(&kv, mutation_li, TimeoutBudget::empty()).await?;

    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 64)?;
    assert_eq!(index.flush_delta(16, TimeoutBudget::empty()).await?, 4);
    let entry = state_entry(&kv, &spec)
      .await?
      .ok_or(Error::CorruptEntry("a live graph lost its entry"))?;
    assert_ne!(entry, 0, "entry still names a deleted node");
    let entry_vec = kv
      .get(&spec.vector_key(entry)?, None, None)
      .await?
      .expect("entry vector row must exist");
    assert!(!entry_vec.is_empty());
    assert!(
      kv.get(&spec.adjacency_key(entry)?, None, None)
        .await?
        .is_some_and(|raw| !anydb_index::decode_node_layers(&raw).is_ok_and(|d| d.tombstone)),
      "entry {entry} is tombstoned"
    );

    let found = index
      .search(&[0.0, 0.0], 3, 8, TimeoutBudget::empty())
      .await?;
    assert!(found.iter().any(|(node, _)| *node == entry));
    assert!(found.iter().all(|(node, _)| *node >= 3));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[test]
fn flush_delta_drops_a_pending_node_of_the_wrong_width() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(60);
    let mut index = KvHnswIndex::new(kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let budget = TimeoutBudget::empty();
    // Establish a two-element graph, then queue a three-element vector directly:
    // the write API rejects it, so only a raw row can simulate a stale width.
    index.put_node(0, &[0.0, 0.0], &[], budget).await?;
    index.enqueue(0, budget).await?;
    while index.flush_delta(8, budget).await? > 0 {}
    let mutation_li = vec![
      CatalogMutation::put(&spec.vector_key(4)?, &encode_vector(&[1.0, 2.0, 3.0])?),
      CatalogMutation::put(&spec.delta_key(4)?, &[1_u8]),
    ];
    commit_mutation_li(&kv, mutation_li, budget).await?;

    assert_eq!(index.flush_delta(8, budget).await?, 1);
    assert!(
      kv.get(&spec.delta_key(4)?, None, None).await?.is_none(),
      "the unusable node kept its queue row"
    );
    assert!(
      kv.get(&spec.vector_key(4)?, None, None).await?.is_none(),
      "the unusable node kept its vector row"
    );
    let entry = state_entry(&kv, &spec).await?;
    assert_eq!(entry, Some(0));
    Ok::<(), Error>(())
  }))?;
  Ok(())
}

#[derive(Clone)]
struct CountingKv {
  inner: ScopedMemKvStore,
  delta_prefix: Vec<u8>,
  adj_prefix: Vec<u8>,
  delta_scans: Rc<Cell<usize>>,
  batch_keys: Rc<Cell<usize>>,
  adj_keys: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new(inner: ScopedMemKvStore, spec: &KvHnsw) -> Result<Self, Error> {
    let base = spec.base_prefix()?;
    let mut delta_prefix = base.clone();
    delta_prefix.push(DELTA_TAG);
    let mut adj_prefix = base;
    adj_prefix.push(ADJACENCY_TAG);
    Ok(Self {
      inner,
      delta_prefix,
      adj_prefix,
      delta_scans: Rc::new(Cell::new(0)),
      batch_keys: Rc::new(Cell::new(0)),
      adj_keys: Rc::new(Cell::new(0)),
    })
  }

  fn reset(&self) {
    self.delta_scans.set(0);
    self.batch_keys.set(0);
    self.adj_keys.set(0);
  }
}

struct CountingTxn {
  inner: ScopedMemKvTxn,
}

impl KvTxn for CountingTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for CountingKv {
  type Txn = CountingTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .batch_keys
      .set(self.batch_keys.get().saturating_add(key_li.len()));
    let adj_n = key_li
      .iter()
      .filter(|k| k.starts_with(&self.adj_prefix))
      .count();
    self.adj_keys.set(self.adj_keys.get().saturating_add(adj_n));
    self.inner.batch_get(key_li, ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    if range.start.starts_with(&self.delta_prefix) {
      self
        .delta_scans
        .set(self.delta_scans.get().saturating_add(1));
    }
    self.inner.scan(range, ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.start.starts_with(&self.delta_prefix) {
      self
        .delta_scans
        .set(self.delta_scans.get().saturating_add(1));
    }
    self.inner.scan_into(range, ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(CountingTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

#[test]
fn rv6_05_pending_search_skips_adj_fetches_and_empty_delta_scans() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw_kv = cluster.scoped_by_name("anydb")?;
    let spec = spec(61);
    let counting = CountingKv::new(raw_kv.clone(), &spec)?;
    let budget = TimeoutBudget::empty();

    let mut writer = KvHnswIndex::new(raw_kv.clone(), spec.clone(), VectorMetric::L2, 16)?;
    let vectors: Vec<[f32; 2]> = (0..500_u32).map(|i| [i as f32, 0.0]).collect();
    let writes: Vec<NodeWrite<'_>> = vectors
      .iter()
      .enumerate()
      .map(|(i, v)| NodeWrite {
        node: i as u64,
        vector: v,
        neighbor_li: &[],
      })
      .collect();
    writer.put_and_enqueue_batch(&writes, budget).await?;

    // Cold reader queries 500 unmerged pending vectors: must read <= 2 keys/node
    // (vector + merged adjacency/tombstone).
    counting.reset();
    let reader = KvHnswIndex::new(counting.clone(), spec.clone(), VectorMetric::L2, 64)?;
    let hits = reader.search(&[0.0, 0.0], 10, 16, budget).await?;
    assert_eq!(hits.len(), 10);
    assert_eq!(hits[0].0, 0);
    assert!(
      counting.adj_keys.get() <= 500,
      "pending delta scan must fetch at most 1 merged adj/tombstone key per node"
    );
    assert!(
      counting.batch_keys.get() <= 2 * 500 + 2,
      "expected <= 2*N + meta batch_get keys, got {}",
      counting.batch_keys.get()
    );
    assert_eq!(counting.delta_scans.get(), 1);

    // Flush entire delta queue so state marks `delta_empty = true`.
    while writer.flush_delta(256, budget).await? > 0 {}

    counting.reset();
    let post_flush = reader.search(&[0.0, 0.0], 10, 16, budget).await?;
    assert_eq!(post_flush.len(), 10);
    assert_eq!(post_flush[0].0, 0);
    assert_eq!(
      counting.delta_scans.get(),
      0,
      "search with delta_empty == true must skip scanning delta_prefix()"
    );
    Ok::<(), Error>(())
  }))?;
  Ok(())
}
