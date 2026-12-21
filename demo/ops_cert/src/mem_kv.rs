//! Single-threaded `!Send` in-memory `KvStore` backing `KvCronStore` and `KvTriggerOutbox`.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  ops::Bound,
  rc::Rc,
  time::Instant,
};

use anydb_kv_spi::{
  CommitMode, CommitRes, HlcTs, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, WriteCond,
  WriteItem, WriteOp,
};

type KvMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;

/// Ordered in-memory `!Send` KV store with epoch fencing.
#[derive(Clone, Default)]
pub struct MemKvStore {
  data: KvMap,
  epoch: Rc<Cell<u64>>,
  clock_ms: Rc<Cell<u64>>,
}

impl MemKvStore {
  /// Constructs a new empty store starting at `epoch`.
  pub fn new(epoch: u64) -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      epoch: Rc::new(Cell::new(epoch)),
      clock_ms: Rc::new(Cell::new(1)),
    }
  }

  /// Updates the authoritative epoch for fencing checks.
  pub fn set_epoch(&self, epoch: u64) {
    self.epoch.set(epoch);
  }

  /// Opens a synchronous transaction handle matching `KvStore::begin`.
  pub fn begin_sync(&self) -> MemKvTxn {
    let ts = self.next_ts();
    MemKvTxn {
      store: self.clone(),
      start_ts: ts,
      pending: Vec::new(),
    }
  }

  fn next_ts(&self) -> HlcTs {
    let ms = self.clock_ms.get().saturating_add(1);
    self.clock_ms.set(ms);
    HlcTs::new(ms, 0)
  }

  fn apply_item_li(&self, item_li: &[WriteItem]) -> KvResult<HlcTs> {
    let cur_epoch = self.epoch.get();
    let map = self.data.borrow();
    for item in item_li {
      match item.cond {
        WriteCond::None => {}
        WriteCond::IfAbsent => {
          if map.contains_key(&item.key) {
            return Err(KvErr::AlreadyExists);
          }
        }
        WriteCond::EpochAtLeast(expected) => {
          if cur_epoch < expected {
            return Err(KvErr::StaleEpoch {
              expected,
              actual: cur_epoch,
            });
          }
        }
      }
    }
    drop(map);

    let mut map = self.data.borrow_mut();
    for item in item_li {
      match &item.op {
        WriteOp::Put(val) => {
          map.insert(item.key.clone(), val.clone());
        }
        WriteOp::Delete => {
          map.remove(&item.key);
        }
      }
    }
    Ok(self.next_ts())
  }

  fn scan_sync(&self, range: &KeyRange) -> Vec<KvPair> {
    if range.limit == 0 {
      return Vec::new();
    }
    let map = self.data.borrow();
    let lower = Bound::Included(range.start.as_slice());
    let upper = if range.end.is_empty() {
      Bound::Unbounded
    } else {
      Bound::Excluded(range.end.as_slice())
    };
    let iter = map.range::<[u8], _>((lower, upper));
    if range.reverse {
      iter
        .rev()
        .take(range.limit)
        .map(|(k, v)| KvPair {
          key: k.clone(),
          val: v.clone(),
        })
        .collect()
    } else {
      iter
        .take(range.limit)
        .map(|(k, v)| KvPair {
          key: k.clone(),
          val: v.clone(),
        })
        .collect()
    }
  }
}

/// Write-buffered transaction handle for [`MemKvStore`].
pub struct MemKvTxn {
  store: MemKvStore,
  start_ts: HlcTs,
  pending: Vec<WriteItem>,
}

impl MemKvTxn {
  /// Synchronously commits buffered writes into the backing map.
  pub fn commit_sync(self) -> KvResult<CommitRes> {
    let commit_ts = self.store.apply_item_li(&self.pending)?;
    Ok(CommitRes {
      commit_ts,
      mode: CommitMode::SingleShard,
    })
  }
}

impl KvTxn for MemKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], _deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    Ok(self.store.data.borrow().get(key).cloned())
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let map = self.store.data.borrow();
    Ok(key_li.iter().map(|k| map.get(*k).cloned()).collect())
  }

  async fn scan(&self, range: &KeyRange, _deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    Ok(self.store.scan_sync(range))
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Put(val),
      cond: WriteCond::None,
    });
    Ok(())
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Put(val),
      cond,
    });
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    });
    Ok(())
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.pending.push(WriteItem {
      key,
      op: WriteOp::Delete,
      cond,
    });
    Ok(())
  }

  async fn commit(self, _deadline: Option<Instant>) -> KvResult<CommitRes> {
    self.commit_sync()
  }

  async fn rollback(self) -> KvResult<()> {
    Ok(())
  }
}

impl KvStore for MemKvStore {
  type Txn = MemKvTxn;

  fn epoch(&self) -> u64 {
    self.epoch.get()
  }

  async fn get(
    &self,
    key: &[u8],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Option<Vec<u8>>> {
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    let map = self.data.borrow();
    Ok(key_li.iter().map(|k| map.get(*k).cloned()).collect())
  }

  async fn scan(
    &self,
    range: &KeyRange,
    _read_ts: Option<HlcTs>,
    _deadline: Option<Instant>,
  ) -> KvResult<Vec<KvPair>> {
    Ok(self.scan_sync(range))
  }

  async fn write_batch(
    &self,
    item_li: &[WriteItem],
    _deadline: Option<Instant>,
  ) -> KvResult<HlcTs> {
    self.apply_item_li(item_li)
  }

  async fn begin(&self, _deadline: Option<Instant>) -> KvResult<Self::Txn> {
    Ok(self.begin_sync())
  }
}
