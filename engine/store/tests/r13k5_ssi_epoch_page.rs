//! Paged SSI epoch reclamation boundaries and failure recovery (`0_base_r13k5`).

use std::{cell::Cell, error, rc::Rc};

use anydb_base::{ColId, OwnedDatum};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal,
  WriteItem,
};
use anydb_spi_type::DeadlineMs;
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, ssi_write_key};
use hio::MockRuntime;
use hlc_clock::HlcTs;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 4096;
const PAGE_KEYS: i64 = 256;
const ROW_PER_TXN: i64 = 130;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

async fn seed_rows(
  cluster: &MockKvCluster,
  store: &TableStore,
  cfg: &SqlTxnCfg,
  row_cnt: i64,
) -> TestResult {
  let mut next = 1_i64;
  while next <= row_cnt {
    let batch_end = (next + ROW_PER_TXN - 1).min(row_cnt);
    let mut txn = begin(cluster, cfg.clone()).await?;
    for id in next..=batch_end {
      store.insert(&mut txn, &Handle::Int(id), &row(id, "v"))?;
    }
    txn.commit().await?;
    next = batch_end + 1;
  }
  Ok(())
}

fn epoch_key_li(store: &TableStore, row_cnt: i64) -> Vec<Vec<u8>> {
  (1..=row_cnt)
    .map(|id| ssi_write_key(PHYS_TABLE, &store.row_key(&Handle::Int(id))))
    .collect()
}

async fn raw_get(
  client: &ScopedMemKvStore,
  key: &[u8],
) -> Result<Option<Vec<u8>>, Box<dyn error::Error>> {
  Ok(client.get(key, None, None).await?)
}

async fn next_ts(cluster: &MockKvCluster) -> Result<u64, Box<dyn error::Error>> {
  let probe = begin(cluster, SqlTxnCfg::new()).await?;
  let ts = probe.start_ts();
  drop(probe);
  Ok(ts)
}

/// Store wrapper that fails epoch watermark reads on demand.
#[derive(Clone)]
struct FailReadStore {
  inner: ScopedMemKvStore,
  fail_get: Rc<Cell<bool>>,
}

impl FailReadStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      fail_get: Rc::new(Cell::new(false)),
    })
  }
}

impl KvStore for FailReadStore {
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
    if self.fail_get.get() {
      return Err(KvErr::Unavailable("injected epoch read failure".into()));
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.fail_get.get() {
      return Err(KvErr::Unavailable("injected epoch read failure".into()));
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.fail_get.get() {
      return Err(KvErr::Unavailable("injected epoch read failure".into()));
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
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

#[test]
fn r13k5_page_entry_reports_empty_ranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let safe_ts = next_ts(&cluster).await?;
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, None, &[]).await?,
      (0, None)
    );
    Ok(())
  })
}

#[test]
fn r13k5_exact_page_sweep_reports_cursor_and_finishes_empty() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg, PAGE_KEYS).await?;
    let key_li = epoch_key_li(&store, PAGE_KEYS);
    let safe_ts = next_ts(&cluster).await?;
    let raw = cluster.scoped_by_name("anydb")?;
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;

    let (deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
      .await?;
    assert_eq!(deleted, PAGE_KEYS as usize);
    let cursor = next.ok_or("a full page must expose its next cursor")?;
    assert!(
      cursor.as_slice() > key_li[(PAGE_KEYS - 1) as usize].as_slice(),
      "cursor must advance past the last scanned key"
    );
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }

    let (deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(deleted, 0);
    assert!(next.is_none());
    Ok(())
  })
}

#[test]
fn r13k5_cross_page_sweep_deletes_exact_boundary() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    let row_cnt = PAGE_KEYS + 4;
    seed_rows(&cluster, &store, &cfg, row_cnt).await?;
    let key_li = epoch_key_li(&store, row_cnt);
    let safe_ts = next_ts(&cluster).await?;
    let raw = cluster.scoped_by_name("anydb")?;
    let gc = begin(&cluster, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, PAGE_KEYS as usize);
    assert!(
      raw_get(&raw, &key_li[(PAGE_KEYS - 1) as usize])
        .await?
        .is_none()
    );
    assert!(
      raw_get(&raw, &key_li[PAGE_KEYS as usize])
        .await?
        .is_some(),
      "the next page must stay intact until its cursor runs"
    );
    let cursor = next.ok_or("cross-page sweep must return a cursor")?;

    let (second_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(second_deleted, (row_cnt - PAGE_KEYS) as usize);
    assert!(next.is_none());
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    Ok(())
  })
}

#[test]
fn r13k5_second_page_read_failure_resumes_from_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    let row_cnt = PAGE_KEYS + 4;
    seed_rows(&cluster, &store, &cfg, row_cnt).await?;
    let key_li = epoch_key_li(&store, row_cnt);
    let safe_ts = next_ts(&cluster).await?;
    let raw = cluster.scoped_by_name("anydb")?;
    let client = FailReadStore::new(&cluster)?;
    let fail_get = Rc::clone(&client.fail_get);
    let gc = SqlTxn::begin(client, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, PAGE_KEYS as usize);
    let cursor = next.ok_or("first page must return its resume cursor")?;

    fail_get.set(true);
    let err = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await
      .err()
      .ok_or("expected injected read failure on the second page")?;
    assert!(matches!(err, Error::Kv(KvErr::Unavailable(_))));
    for key in &key_li[PAGE_KEYS as usize..] {
      assert!(
        raw_get(&raw, key).await?.is_some(),
        "a failed page read must not delete its keys"
      );
    }

    fail_get.set(false);
    let (resumed_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(resumed_deleted, (row_cnt - PAGE_KEYS) as usize);
    assert!(next.is_none());
    for key in &key_li {
      assert!(raw_get(&raw, key).await?.is_none());
    }
    assert_eq!(
      gc.gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
        .await?,
      (0, None)
    );
    Ok(())
  })
}
