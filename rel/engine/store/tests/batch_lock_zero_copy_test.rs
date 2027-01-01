//! Zero-copy ownership and deduplication fast-path tests for `batch_lock`.

use std::{cell::RefCell, error, rc::Rc, slice::from_ref};

use anydb_base::{LockStrength, LockWait};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg};
use hio::MockRuntime;
use hlc_clock::HlcTs;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Default)]
struct KvTrace {
  store_batch_calls: Vec<Vec<Vec<u8>>>,
  txn_batch_calls: Vec<Vec<Vec<u8>>>,
  latest_ptrs: Vec<Option<usize>>,
  txn_ptrs: Vec<Option<usize>>,
}

#[derive(Clone)]
struct PtrTrackingKv {
  inner: MemKvStore,
  trace: Rc<RefCell<KvTrace>>,
}

impl PtrTrackingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      trace: Rc::new(RefCell::new(KvTrace::default())),
    }
  }

  fn reset(&self) {
    *self.trace.borrow_mut() = KvTrace::default();
  }

  fn store_batch_calls(&self) -> Vec<Vec<Vec<u8>>> {
    self.trace.borrow().store_batch_calls.clone()
  }

  fn txn_batch_calls(&self) -> Vec<Vec<Vec<u8>>> {
    self.trace.borrow().txn_batch_calls.clone()
  }

  fn latest_ptrs(&self) -> Vec<Option<usize>> {
    self.trace.borrow().latest_ptrs.clone()
  }

  fn txn_ptrs(&self) -> Vec<Option<usize>> {
    self.trace.borrow().txn_ptrs.clone()
  }
}

struct PtrTrackingTxn {
  inner: MemKvTxn,
  trace: Rc<RefCell<KvTrace>>,
}

impl KvTxn for PtrTrackingTxn {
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
    let out = self.inner.batch_get(key_li, deadline).await?;
    let mut trace = self.trace.borrow_mut();
    trace
      .txn_batch_calls
      .push(key_li.iter().map(|k| k.to_vec()).collect());
    trace.txn_ptrs = out
      .iter()
      .map(|val| val.as_ref().map(|bytes| bytes.as_ptr().addr()))
      .collect();
    Ok(out)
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

impl KvStore for PtrTrackingKv {
  type Txn = PtrTrackingTxn;

  fn epoch(&self) -> Epoch {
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
    let out = self.inner.batch_get(key_li, read_ts, deadline).await?;
    let mut trace = self.trace.borrow_mut();
    trace
      .store_batch_calls
      .push(key_li.iter().map(|k| k.to_vec()).collect());
    if read_ts.is_none() {
      trace.latest_ptrs = out
        .iter()
        .map(|val| val.as_ref().map(|bytes| bytes.as_ptr().addr()))
        .collect();
    }
    Ok(out)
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
    Ok(PtrTrackingTxn {
      inner: self.inner.begin(deadline).await?,
      trace: Rc::clone(&self.trace),
    })
  }
}

fn ptrs_of(values: &[Option<Vec<u8>>]) -> Vec<Option<usize>> {
  values
    .iter()
    .map(|val| val.as_ref().map(|bytes| bytes.as_ptr().addr()))
    .collect()
}

fn make_kv_pair(idx: usize) -> (Vec<u8>, Vec<u8>) {
  (
    format!("k-{idx:03}").into_bytes(),
    format!("payload-value-{idx:03}-zero-copy").into_bytes(),
  )
}

async fn seed_pairs(kv: &PtrTrackingKv, pairs: &[(Vec<u8>, Vec<u8>)]) -> TestResult {
  let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
  for (key, val) in pairs {
    txn.put(key, val)?;
  }
  txn.commit().await?;
  Ok(())
}

#[test]
fn batch_get_for_update_unique_paths_preserve_buffer_ownership() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = PtrTrackingKv::new();
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..16).map(make_kv_pair).collect();
    seed_pairs(&kv, &pairs).await?;

    let cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::ReadCommitted);

    // 1. Empty and single-key direct passthrough.
    let mut txn = SqlTxn::begin(kv.clone(), cfg.clone()).await?;
    assert!(
      txn
        .batch_get_for_update(&[], LockStrength::Update, LockWait::Block)
        .await?
        .is_empty()
    );
    kv.reset();
    let single_owned = txn
      .batch_get_for_update(from_ref(&pairs[0].0), LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(single_owned, vec![Some(pairs[0].1.clone())]);
    assert_eq!(ptrs_of(&single_owned), kv.latest_ptrs());

    kv.reset();
    let single_slice = txn
      .batch_get_for_update_slices(
        &[pairs[1].0.as_slice()],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert_eq!(single_slice, vec![Some(pairs[1].1.clone())]);
    assert_eq!(ptrs_of(&single_slice), kv.latest_ptrs());
    txn.rollback().await?;

    // 2. Small unsorted unique batch (<= 8 keys) moves buffers without cloning.
    let mut small_txn = SqlTxn::begin(kv.clone(), cfg.clone()).await?;
    let small_keys = [
      pairs[5].0.as_slice(),
      pairs[2].0.as_slice(),
      pairs[7].0.as_slice(),
      pairs[1].0.as_slice(),
      pairs[4].0.as_slice(),
    ];
    kv.reset();
    let small_out = small_txn
      .batch_get_for_update_slices(&small_keys, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(
      small_out,
      vec![
        Some(pairs[5].1.clone()),
        Some(pairs[2].1.clone()),
        Some(pairs[7].1.clone()),
        Some(pairs[1].1.clone()),
        Some(pairs[4].1.clone()),
      ]
    );
    assert_eq!(ptrs_of(&small_out), kv.latest_ptrs());
    small_txn.rollback().await?;

    // 3. Large sorted unique batch (> 8 keys) moves buffers without cloning.
    let mut sorted_txn = SqlTxn::begin(kv.clone(), cfg.clone()).await?;
    let sorted_keys: Vec<&[u8]> = pairs.iter().map(|(k, _)| k.as_slice()).collect();
    kv.reset();
    let sorted_out = sorted_txn
      .batch_get_for_update_slices(&sorted_keys, LockStrength::Share, LockWait::NoWait)
      .await?;
    let sorted_expected: Vec<Option<Vec<u8>>> =
      pairs.iter().map(|(_, v)| Some(v.clone())).collect();
    assert_eq!(sorted_out, sorted_expected);
    assert_eq!(ptrs_of(&sorted_out), kv.latest_ptrs());
    sorted_txn.rollback().await?;

    // 4. Large unsorted unique batch (> 8 keys) moves buffers without cloning.
    let mut rev_txn = SqlTxn::begin(kv.clone(), cfg).await?;
    let rev_keys: Vec<&[u8]> = pairs.iter().rev().map(|(k, _)| k.as_slice()).collect();
    kv.reset();
    let rev_out = rev_txn
      .batch_get_for_update_slices(&rev_keys, LockStrength::Update, LockWait::SkipLocked)
      .await?;
    let rev_expected: Vec<Option<Vec<u8>>> =
      pairs.iter().rev().map(|(_, v)| Some(v.clone())).collect();
    assert_eq!(rev_out, rev_expected);
    assert_eq!(ptrs_of(&rev_out), kv.latest_ptrs());
    rev_txn.rollback().await?;

    Ok(())
  }))
}

#[test]
fn batch_get_for_update_mixed_overlay_and_duplicate_batches_stay_exact() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = PtrTrackingKv::new();
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..12).map(make_kv_pair).collect();
    seed_pairs(&kv, &pairs).await?;

    let ssi_cfg = SqlTxnCfg::new()
      .pessimistic()
      .with_isolation(IsolationLevel::Serializable);

    // Mixed overlay + fetched unique batch keeps fetched buffer ownership.
    let mut mixed_txn = SqlTxn::begin(kv.clone(), ssi_cfg.clone()).await?;
    mixed_txn.put(&pairs[0].0, b"overlay-zero")?;
    mixed_txn.put(&pairs[2].0, b"overlay-two")?;
    kv.reset();
    let mixed_out = mixed_txn
      .batch_get_for_update_slices(
        &[
          pairs[0].0.as_slice(),
          pairs[1].0.as_slice(),
          pairs[2].0.as_slice(),
          pairs[3].0.as_slice(),
        ],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(
      kv.store_batch_calls(),
      vec![
        vec![pairs[0].0.clone(), pairs[2].0.clone()],
        vec![pairs[1].0.clone(), pairs[3].0.clone()],
      ]
    );
    assert_eq!(mixed_out[0].as_deref(), Some(b"overlay-zero".as_slice()));
    assert_eq!(mixed_out[1].as_deref(), Some(pairs[1].1.as_slice()));
    assert_eq!(mixed_out[2].as_deref(), Some(b"overlay-two".as_slice()));
    assert_eq!(mixed_out[3].as_deref(), Some(pairs[3].1.as_slice()));
    assert_eq!(
      vec![
        mixed_out[1].as_ref().map(|v| v.as_ptr().addr()),
        mixed_out[3].as_ref().map(|v| v.as_ptr().addr()),
      ],
      kv.latest_ptrs()
    );
    mixed_txn.rollback().await?;

    // Small duplicate batch (<= 8) deduplicates without HashMap and expands duplicates.
    let mut dup_small = SqlTxn::begin(kv.clone(), ssi_cfg.clone()).await?;
    kv.reset();
    let small_dup_out = dup_small
      .batch_get_for_update_slices(
        &[
          pairs[1].0.as_slice(),
          pairs[0].0.as_slice(),
          pairs[1].0.as_slice(),
          pairs[2].0.as_slice(),
          pairs[0].0.as_slice(),
        ],
        LockStrength::Update,
        LockWait::Block,
      )
      .await?;
    assert_eq!(
      kv.store_batch_calls(),
      vec![vec![
        pairs[1].0.clone(),
        pairs[0].0.clone(),
        pairs[2].0.clone()
      ]]
    );
    assert_eq!(
      small_dup_out,
      vec![
        Some(pairs[1].1.clone()),
        Some(pairs[0].1.clone()),
        Some(pairs[1].1.clone()),
        Some(pairs[2].1.clone()),
        Some(pairs[0].1.clone()),
      ]
    );
    dup_small.rollback().await?;

    // Large duplicate batch (> 8 keys) deduplicates via HashMap and expands every slot.
    let mut dup_large = SqlTxn::begin(kv.clone(), ssi_cfg.clone()).await?;
    let dup_large_keys = [
      pairs[3].0.as_slice(),
      pairs[1].0.as_slice(),
      pairs[3].0.as_slice(),
      pairs[2].0.as_slice(),
      pairs[1].0.as_slice(),
      pairs[0].0.as_slice(),
      pairs[2].0.as_slice(),
      pairs[0].0.as_slice(),
      pairs[3].0.as_slice(),
      pairs[1].0.as_slice(),
    ];
    kv.reset();
    let large_dup_out = dup_large
      .batch_get_for_update_slices(&dup_large_keys, LockStrength::Update, LockWait::Block)
      .await?;
    assert_eq!(
      kv.store_batch_calls(),
      vec![vec![
        pairs[3].0.clone(),
        pairs[1].0.clone(),
        pairs[2].0.clone(),
        pairs[0].0.clone(),
      ]]
    );
    assert_eq!(
      large_dup_out,
      vec![
        Some(pairs[3].1.clone()),
        Some(pairs[1].1.clone()),
        Some(pairs[3].1.clone()),
        Some(pairs[2].1.clone()),
        Some(pairs[1].1.clone()),
        Some(pairs[0].1.clone()),
        Some(pairs[2].1.clone()),
        Some(pairs[0].1.clone()),
        Some(pairs[3].1.clone()),
        Some(pairs[1].1.clone()),
      ]
    );
    dup_large.rollback().await?;

    // Contended SkipLocked bisects and keeps buffer ownership for acquired keys.
    let mut holder = SqlTxn::begin(kv.clone(), ssi_cfg.clone()).await?;
    holder
      .get_for_update(&pairs[1].0, LockStrength::Update, LockWait::Block)
      .await?;
    let mut reader = SqlTxn::begin(kv.clone(), ssi_cfg).await?;
    kv.reset();
    let skip_out = reader
      .batch_get_for_update_slices(
        &[
          pairs[0].0.as_slice(),
          pairs[1].0.as_slice(),
          pairs[2].0.as_slice(),
        ],
        LockStrength::Update,
        LockWait::SkipLocked,
      )
      .await?;
    assert!(skip_out[1].is_none());
    assert_eq!(skip_out[0].as_deref(), Some(pairs[0].1.as_slice()));
    assert_eq!(skip_out[2].as_deref(), Some(pairs[2].1.as_slice()));
    assert_eq!(
      vec![
        skip_out[0].as_ref().map(|v| v.as_ptr().addr()),
        skip_out[2].as_ref().map(|v| v.as_ptr().addr()),
      ],
      kv.latest_ptrs()
    );
    reader.rollback().await?;
    holder.rollback().await?;

    Ok(())
  }))
}

#[test]
fn batch_get_slices_unique_paths_preserve_buffer_ownership() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let kv = PtrTrackingKv::new();
    let pairs: Vec<(Vec<u8>, Vec<u8>)> = (0..12).map(make_kv_pair).collect();
    seed_pairs(&kv, &pairs).await?;

    let mut txn = SqlTxn::begin(kv.clone(), SqlTxnCfg::new()).await?;
    let keys: Vec<&[u8]> = pairs.iter().rev().map(|(k, _)| k.as_slice()).collect();
    kv.reset();
    let out = txn.batch_get_slices(&keys).await?;
    let expected: Vec<Option<Vec<u8>>> = pairs.iter().rev().map(|(_, v)| Some(v.clone())).collect();
    assert_eq!(out, expected);
    assert_eq!(ptrs_of(&out), kv.txn_ptrs());

    kv.reset();
    let dup_out = txn
      .batch_get_slices(&[
        pairs[2].0.as_slice(),
        pairs[0].0.as_slice(),
        pairs[2].0.as_slice(),
      ])
      .await?;
    assert_eq!(
      kv.txn_batch_calls(),
      vec![vec![pairs[2].0.clone(), pairs[0].0.clone()]]
    );
    assert_eq!(
      dup_out,
      vec![
        Some(pairs[2].1.clone()),
        Some(pairs[0].1.clone()),
        Some(pairs[2].1.clone()),
      ]
    );
    txn.rollback().await?;
    Ok(())
  }))
}
