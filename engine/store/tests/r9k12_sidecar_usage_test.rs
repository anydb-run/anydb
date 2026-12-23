//! Sidecar scalar accounting and commit-path bounds without `b'u'` keys.

use std::{cell::Cell, error, rc::Rc};

use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteCond,
  WriteItem, WriteOp,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{SqlTxn, SqlTxnCfg, sidecar_object_byte};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

const LEGACY_ROW_N: u64 = 1_000_000;
const SEED_CHUNK_N: usize = 8_192;

#[derive(Clone)]
struct CountingStore {
  inner: ScopedMemKvStore,
  scan_cnt: Rc<Cell<usize>>,
}

impl CountingStore {
  fn new(inner: ScopedMemKvStore) -> Self {
    Self {
      inner,
      scan_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for CountingStore {
  type Txn = <ScopedMemKvStore as KvStore>::Txn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get() + 1);
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(item_li, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self
      .inner
      .write_batch_fenced(fence_li, item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.inner.begin(deadline).await
  }
}

async fn begin(
  store: CountingStore,
  owner: u64,
) -> Result<SqlTxn<CountingStore>, Box<dyn error::Error>> {
  let cfg = SqlTxnCfg::new()
    .with_keyspace_id(store.inner.codec().id())
    .with_owner(Some(owner));
  Ok(SqlTxn::begin(store, cfg).await?)
}

fn sidecar_key(prefix: &[u8], index: u64) -> Vec<u8> {
  let mut key = prefix.to_vec();
  key.extend_from_slice(&index.to_be_bytes());
  key
}

async fn seed_legacy_sidecar(
  store: &ScopedMemKvStore,
  prefix: &[u8],
  count: u64,
) -> Result<(), Box<dyn error::Error>> {
  let mut index = 0_u64;
  while index < count {
    let end = (index + SEED_CHUNK_N as u64).min(count);
    let mut item_li = Vec::with_capacity((end - index) as usize);
    while index < end {
      item_li.push(WriteItem {
        key: sidecar_key(prefix, index),
        op: WriteOp::Put(vec![1]),
        cond: WriteCond::None,
      });
      index += 1;
    }
    store.write_batch(&item_li, None).await?;
  }
  Ok(())
}

#[test]
fn commit_path_never_scans_million_legacy_sidecar_rows() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let store = CountingStore::new(raw.clone());
    let prefix = b"S".to_vec();
    seed_legacy_sidecar(&raw, &prefix, LEGACY_ROW_N).await?;
    let scans_before = store.scan_cnt.get();

    let mut txn = begin(store.clone(), 77).await?;
    let touched = prefix.clone();
    txn.put(&touched, b"new")?;
    txn.record_sidecar_object(&touched, None, Some(b"new"));
    let outcome = txn.commit().await?;

    assert_eq!(store.scan_cnt.get(), scans_before);
    let expected = i64::try_from(sidecar_object_byte(&touched, b"new"))?;
    assert_eq!(outcome.usage.storage_byte_delta, expected);
    assert_eq!(outcome.usage.write_row_cnt, 0);
    assert!(
      raw.scan(&KeyRange::forward(b"u", b"v", 1), None, None).await?.is_empty(),
      "sidecar commit must write zero b'u' owner keys"
    );
    Ok(())
  }))
}

#[test]
fn concurrent_transactions_charge_exact_delta_for_touched_keys() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let raw = cluster.scoped_by_name("anydb")?;
    let store = CountingStore::new(raw.clone());
    let prefix = b"C".to_vec();
    seed_legacy_sidecar(&raw, &prefix, 2_048).await?;
    let scans_before = store.scan_cnt.get();

    let key_a = prefix.clone();
    let key_b = {
      let mut key = prefix.clone();
      key.push(0xff);
      key
    };
    let mut txn_a = begin(store.clone(), 101).await?;
    let mut txn_b = begin(store.clone(), 102).await?;
    txn_a.put(&key_a, b"a")?;
    txn_a.record_sidecar_object(&key_a, None, Some(b"a"));
    let commit_a = txn_a.commit().await?;
    txn_b.put(&key_b, b"bb")?;
    txn_b.record_sidecar_object(&key_b, None, Some(b"bb"));
    let commit_b = txn_b.commit().await?;

    assert_eq!(store.scan_cnt.get(), scans_before);
    assert_eq!(
      commit_a.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key_a, b"a"))?
    );
    assert_eq!(
      commit_b.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key_b, b"bb"))?
    );

    // Updating key_a charges only the physical before/after difference.
    let mut txn_u = begin(store.clone(), 103).await?;
    txn_u.put(&key_a, b"aaaa")?;
    txn_u.record_sidecar_object(&key_a, Some(b"a"), Some(b"aaaa"));
    let commit_u = txn_u.commit().await?;
    let before = i64::try_from(sidecar_object_byte(&key_a, b"a"))?;
    let after = i64::try_from(sidecar_object_byte(&key_a, b"aaaa"))?;
    assert_eq!(commit_u.usage.storage_byte_delta, after - before);

    // Deleting key_a charges the exact negative previous width.
    let mut txn_d = begin(store, 104).await?;
    txn_d.delete(&key_a)?;
    txn_d.record_sidecar_object(&key_a, Some(b"aaaa"), None);
    let commit_d = txn_d.commit().await?;
    assert_eq!(commit_d.usage.storage_byte_delta, -after);
    Ok(())
  }))
}

#[test]
fn flushed_sidecar_writes_report_delta_at_commit() -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = CountingStore::new(cluster.scoped_by_name("anydb")?);
    let prefix = b"G".to_vec();
    let key = sidecar_key(&prefix, 1);

    let mut txn = begin(store, 9).await?;
    txn.put(&key, b"row")?;
    txn.flush_chunk().await?;
    txn.record_sidecar_object(&key, None, Some(b"row"));
    let outcome = txn.commit().await?;

    assert_eq!(
      outcome.usage.storage_byte_delta,
      i64::try_from(sidecar_object_byte(&key, b"row"))?
    );
    Ok(())
  }))
}
