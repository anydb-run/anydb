//! SSI epoch batch deletion retries with fresh transaction identities (`0_base_r13k4`).

use std::{
  cell::{Cell, RefCell},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, DeadlineMs, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, ssi_write_key};
use hio::MockRuntime;
use hlc_clock::HlcTs;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 4096;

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

#[derive(Debug, Clone)]
struct CommitLog {
  start_ts: HlcTs,
  mutation_cnt: usize,
  first_key: Option<Vec<u8>>,
}

#[derive(Default)]
struct InjectState {
  commit_log: RefCell<Vec<CommitLog>>,
  partial_conflict: Cell<bool>,
  concurrent_target: RefCell<Option<Vec<u8>>>,
  concurrent_value: RefCell<Vec<u8>>,
}

#[derive(Clone)]
struct InjectStore {
  inner: ScopedMemKvStore,
  state: Rc<InjectState>,
}

impl InjectStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn error::Error>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      state: Rc::new(InjectState::default()),
    })
  }
}

struct InjectTxn {
  inner: ScopedMemKvTxn,
  store: ScopedMemKvStore,
  state: Rc<InjectState>,
  first_key: Option<Vec<u8>>,
  mutation_cnt: usize,
}

impl KvTxn for InjectTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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
    if self.first_key.is_none() {
      self.first_key = Some(key.clone());
    }
    self.mutation_cnt += 1;
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if self.first_key.is_none() {
      self.first_key = Some(key.clone());
    }
    self.mutation_cnt += 1;
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    if self.first_key.is_none() {
      self.first_key = Some(key.clone());
    }
    self.mutation_cnt += 1;
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if self.first_key.is_none() {
      self.first_key = Some(key.clone());
    }
    self.mutation_cnt += 1;
    self.inner.delete_cond(key, cond)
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

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.state.commit_log.borrow_mut().push(CommitLog {
      start_ts: self.inner.start_ts(),
      mutation_cnt: self.mutation_cnt,
      first_key: self.first_key.clone(),
    });
    let target = if self.state.partial_conflict.replace(false) {
      self.state.concurrent_target.borrow_mut().take()
    } else {
      None
    };
    if let Some(target) = target {
      let value = self.state.concurrent_value.borrow().clone();
      self
        .store
        .write_batch(
          &[WriteItem {
            key: target,
            op: WriteOp::Put(value),
            cond: WriteCond::None,
          }],
          None,
        )
        .await?;
    }
    self.inner.commit(deadline).await
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.state.commit_log.borrow_mut().push(CommitLog {
      start_ts: self.inner.start_ts(),
      mutation_cnt: self.mutation_cnt,
      first_key: self.first_key.clone(),
    });
    let target = if self.state.partial_conflict.replace(false) {
      self.state.concurrent_target.borrow_mut().take()
    } else {
      None
    };
    if let Some(target) = target {
      let value = self.state.concurrent_value.borrow().clone();
      self
        .store
        .write_batch(
          &[WriteItem {
            key: target,
            op: WriteOp::Put(value),
            cond: WriteCond::None,
          }],
          None,
        )
        .await?;
    }
    self.inner.commit_fenced(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for InjectStore {
  type Txn = InjectTxn;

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
    Ok(InjectTxn {
      inner: self.inner.begin(deadline).await?,
      store: self.inner.clone(),
      state: Rc::clone(&self.state),
      first_key: None,
      mutation_cnt: 0,
    })
  }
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

async fn gc_ssi_epoch_all<B: KvStore>(
  txn: &SqlTxn<B>,
  phys_table_id: i64,
  safe_watermark_ts: Option<u64>,
) -> Result<usize, Box<dyn error::Error>> {
  let mut deleted = 0_usize;
  let mut cursor = Vec::new();
  loop {
    let (page_deleted, next) = txn
      .gc_ssi_epoch_page(phys_table_id, safe_watermark_ts, &cursor)
      .await?;
    deleted += page_deleted;
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(deleted)
}

#[test]
fn conflicting_batch_retry_uses_fresh_txn_and_preserves_concurrent_update() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg).await?;
    for id in 1..=4 {
      store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
    }
    setup.commit().await?;

    let key_li: Vec<Vec<u8>> = (1..=4)
      .map(|id| ssi_write_key(PHYS_TABLE, &store.row_key(&Handle::Int(id))))
      .collect();
    let safe_ts = next_ts(&cluster).await?;
    let concurrent_value = 42_u64.to_be_bytes().to_vec();

    let inject = InjectStore::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    state.partial_conflict.set(true);
    *state.concurrent_target.borrow_mut() = Some(key_li[1].clone());
    *state.concurrent_value.borrow_mut() = concurrent_value.clone();

    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, Some(safe_ts)).await?,
      3
    );

    {
      let log = state.commit_log.borrow();
      assert_eq!(
        log.len(),
        2,
        "one conflict plus one full-batch retry, no per-key commits"
      );
      assert_ne!(
        log[0].start_ts, log[1].start_ts,
        "retry must use a fresh identity"
      );
      assert_eq!(log[0].mutation_cnt, 4);
      assert_eq!(log[1].mutation_cnt, 3);
      assert_eq!(log[0].first_key.as_deref(), Some(key_li[0].as_slice()));
      assert_eq!(log[1].first_key.as_deref(), Some(key_li[0].as_slice()));
    }

    assert!(raw_get(&client, &key_li[0]).await?.is_none());
    assert_eq!(
      raw_get(&client, &key_li[1]).await?,
      Some(concurrent_value),
      "concurrent update must survive the retried batch"
    );
    assert!(raw_get(&client, &key_li[2]).await?.is_none());
    assert!(raw_get(&client, &key_li[3]).await?.is_none());
    Ok(())
  })
}

#[test]
fn conflict_free_batch_deletes_in_one_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut setup = begin(&cluster, cfg).await?;
    for id in 1..=5 {
      store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
    }
    setup.commit().await?;
    let key_li: Vec<Vec<u8>> = (1..=5)
      .map(|id| ssi_write_key(PHYS_TABLE, &store.row_key(&Handle::Int(id))))
      .collect();
    let safe_ts = next_ts(&cluster).await?;

    let inject = InjectStore::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;
    assert_eq!(
      gc_ssi_epoch_all(&gc, PHYS_TABLE, Some(safe_ts)).await?,
      5
    );
    {
      let log = state.commit_log.borrow();
      assert_eq!(log.len(), 1);
      assert_eq!(log[0].mutation_cnt, 5);
    }
    for key in &key_li {
      assert!(raw_get(&client, key).await?.is_none());
    }
    Ok(())
  })
}

#[test]
fn paged_sweep_clears_256_keys_per_page_and_preserves_tail_until_cursor() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let client = cluster.scoped_by_name("anydb")?;
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let total = 260_i64;
    for batch in 0..2 {
      let mut setup = begin(&cluster, cfg.clone()).await?;
      for offset in 1..=130 {
        let id = batch * 130 + offset;
        store.insert(&mut setup, &Handle::Int(id), &row(id, "v"))?;
      }
      setup.commit().await?;
    }
    let key_li: Vec<Vec<u8>> = (1..=total)
      .map(|id| ssi_write_key(PHYS_TABLE, &store.row_key(&Handle::Int(id))))
      .collect();
    let safe_ts = next_ts(&cluster).await?;

    let inject = InjectStore::new(&cluster)?;
    let state = Rc::clone(&inject.state);
    let gc = SqlTxn::begin(inject, SqlTxnCfg::new()).await?;

    let (first_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
      .await?;
    assert_eq!(first_deleted, 256);
    assert!(next.is_some());
    assert_eq!(state.commit_log.borrow().len(), 1);
    assert!(raw_get(&client, &key_li[0]).await?.is_none());
    assert!(
      raw_get(&client, &key_li[(total - 1) as usize]).await?.is_some(),
      "remaining keys wait for the next GC cycle"
    );

    let cursor = next.unwrap_or_default();
    let (second_deleted, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(second_deleted, (total - 256) as usize);
    assert!(next.is_none());
    for key in &key_li {
      assert!(raw_get(&client, key).await?.is_none());
    }
    Ok(())
  })
}
