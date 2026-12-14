//! r4c3a regressions: append-only hot-lexeme deltas, one TSO clock for insert
//! and delete, strict delta decoding and per-lexeme delta reads.

use std::{
  cell::{Cell, RefCell},
  error::Error as StdError,
  rc::Rc,
};

use anydb_autoid::{AutoIdCfg, BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, IndexId, TenantId, TimeoutBudget};
use anydb_fts::{
  Error as GinError, KvPair,
  codec::DeltaChunk,
  gin::{DELTA_GEN_BITS, GinConfig, GinDocKey, GinStore, GinWriteKey, ShardedGin, TiKvGinStore},
};
use anydb_fts_core::TsQuery;
use anydb_index::Handle;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg};
use hio::MockRuntime;

type TestError = Box<dyn StdError>;
/// One recorded scan bound.
type ScanBound = (Vec<u8>, Option<Vec<u8>>);
type Alloc = BoundedAutoIdCache<TiKvAutoIdStore<MockTiKvClient>>;

/// Records the keys one GIN operation reads and writes.
struct Probe {
  /// First key of the delta tag range.
  delta_begin: Vec<u8>,
  /// Keys passed to `get`.
  get_key_li: RefCell<Vec<Vec<u8>>>,
  /// Keys passed to `put`.
  put_key_li: RefCell<Vec<Vec<u8>>>,
  /// Keys passed to `batch_get`.
  batch_key_li: RefCell<Vec<Vec<u8>>>,
  /// Scan bounds as `(begin, end)`.
  scan_li: RefCell<Vec<ScanBound>>,
  /// Batch-read calls.
  batch_call_cnt: Cell<usize>,
}

impl Probe {
  fn new(gin: &ShardedGin) -> Self {
    Self {
      delta_begin: gin.key().delta_range().begin,
      get_key_li: RefCell::new(Vec::new()),
      put_key_li: RefCell::new(Vec::new()),
      batch_key_li: RefCell::new(Vec::new()),
      scan_li: RefCell::new(Vec::new()),
      batch_call_cnt: Cell::new(0),
    }
  }

  fn clear(&self) {
    self.get_key_li.borrow_mut().clear();
    self.put_key_li.borrow_mut().clear();
    self.batch_key_li.borrow_mut().clear();
    self.scan_li.borrow_mut().clear();
    self.batch_call_cnt.set(0);
  }

  /// Whether one key lives under the delta tag.
  fn is_delta(&self, key: &[u8]) -> bool {
    key.starts_with(&self.delta_begin)
  }

  /// Keys written to the delta tag range.
  fn delta_put_key_li(&self) -> Vec<Vec<u8>> {
    self
      .put_key_li
      .borrow()
      .iter()
      .filter(|key| self.is_delta(key))
      .cloned()
      .collect()
  }
}

/// One [`GinStore`] that records every key access before delegating.
struct ProbeStore<'a> {
  /// Wrapped transaction store.
  inner: TiKvGinStore<'a, MockTiKvClient>,
  /// Shared access log.
  probe: Rc<Probe>,
}

impl<'a> ProbeStore<'a> {
  fn new(txn: &'a mut SqlTxn<MockTiKvClient>, probe: Rc<Probe>) -> Self {
    Self {
      inner: TiKvGinStore::new(txn),
      probe,
    }
  }
}

impl GinStore for ProbeStore<'_> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> anydb_fts::Result<Option<Vec<u8>>> {
    self.probe.get_key_li.borrow_mut().push(key.to_vec());
    self.inner.get(key, budget).await
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<Option<Vec<u8>>>> {
    self
      .probe
      .batch_call_cnt
      .set(self.probe.batch_call_cnt.get() + 1);
    self
      .probe
      .batch_key_li
      .borrow_mut()
      .extend_from_slice(key_li);
    self.inner.batch_get(key_li, budget).await
  }

  async fn put(
    &mut self,
    key: &[u8],
    value: &[u8],
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<()> {
    self.probe.put_key_li.borrow_mut().push(key.to_vec());
    self.inner.put(key, value, budget).await
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> anydb_fts::Result<()> {
    self.inner.delete(key, budget).await
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> anydb_fts::Result<Vec<KvPair>> {
    self
      .probe
      .scan_li
      .borrow_mut()
      .push((begin.to_vec(), end.map(<[u8]>::to_vec)));
    self.inner.scan(begin, end, limit, budget).await
  }
}

/// One write context at an explicit PD TSO millisecond.
fn write_at(now_ms: u64) -> GinWriteKey {
  GinWriteKey::new(
    GinDocKey::new(TenantId(1), DatabaseId(1)),
    now_ms,
    TimeoutBudget::empty(),
  )
}

/// First millisecond of one delta generation.
fn generation_start(generation: u32) -> u64 {
  u64::from(generation) << DELTA_GEN_BITS
}

/// Builds one shared document-number sequence over the mock cluster.
fn allocator(cluster: &MockCluster) -> Result<Alloc, TestError> {
  let keyspace = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), keyspace);
  Ok(BoundedAutoIdCache::new(
    TiKvAutoIdStore::new(client),
    AutoIdCfg::default(),
  )?)
}

/// Opens one mock transaction over `cluster`.
async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, TestError> {
  let codec = cluster.codec("anydb")?;
  let backend = MockTiKvClient::new(cluster.clone(), codec);
  Ok(SqlTxn::begin(backend, SqlTxnCfg::new()).await?)
}

/// Document-number context of a zero-TSO write.
fn write() -> GinWriteKey {
  write_at(0)
}

/// Integer handle of one document.
fn handle(index: usize) -> Handle {
  Handle::Int(index as i64)
}

#[test]
fn concurrent_hot_lexeme_writers_append_private_rows() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(3072, IndexId::new(61), None))?;
    let alloc = allocator(&cluster)?;
    let probe = Rc::new(Probe::new(&gin));
    // Two open transactions index the same hot lexemes without sharing a row.
    let mut left = begin(&cluster).await?;
    let mut right = begin(&cluster).await?;
    let left_doc = {
      let mut store = ProbeStore::new(&mut left, Rc::clone(&probe));
      gin
        .insert_text(&mut store, &alloc, write(), &handle(1), "hot word")
        .await?
    };
    let right_doc = {
      let mut store = ProbeStore::new(&mut right, Rc::clone(&probe));
      gin
        .insert_text(&mut store, &alloc, write(), &handle(2), "hot word")
        .await?
    };
    left.commit().await?;
    right.commit().await?;

    let delta_key_li = probe.delta_put_key_li();
    assert_eq!(
      delta_key_li.len(),
      4,
      "two lexemes of two documents append two delta rows each"
    );
    assert!(
      probe
        .get_key_li
        .borrow()
        .iter()
        .all(|key| !probe.is_delta(key)),
      "a hot delta row is never read back for a read-modify-write"
    );
    let mut sorted_li = delta_key_li.clone();
    sorted_li.sort_unstable();
    sorted_li.dedup();
    assert_eq!(
      sorted_li.len(),
      delta_key_li.len(),
      "every delta write owns a distinct key"
    );

    let mut txn = begin(&cluster).await?;
    let mut hit_li = gin
      .search(
        &mut TiKvGinStore::new(&mut txn),
        &TsQuery::lexeme("hot"),
        TimeoutBudget::empty(),
      )
      .await?;
    hit_li.sort_unstable();
    assert_eq!(
      hit_li,
      [left_doc, right_doc],
      "both concurrent hot-lexeme writers survive"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn multi_lexeme_update_uses_one_batched_read_and_one_commit_pass() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(3073, IndexId::new(62), None))?;
    let alloc = allocator(&cluster)?;
    let probe = Rc::new(Probe::new(&gin));
    let mut txn = begin(&cluster).await?;
    let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
    gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &handle(1),
        "alpha beta gamma delta epsilon",
      )
      .await?;
    probe.clear();
    gin
      .insert_text(
        &mut store,
        &alloc,
        write(),
        &handle(1),
        "alpha beta gamma delta zeta",
      )
      .await?;
    assert_eq!(
      probe.batch_call_cnt.get(),
      1,
      "the old document row and vector row are loaded with one batched read"
    );
    assert_eq!(
      probe.batch_key_li.borrow().len(),
      2,
      "the batched read covers exactly the document row and its vector row"
    );
    assert!(
      probe
        .get_key_li
        .borrow()
        .iter()
        .all(|key| !probe.is_delta(key)),
      "the five lexemes never cost one delta read each"
    );
    assert_eq!(
      probe.delta_put_key_li().len(),
      10,
      "every old and new lexeme is aggregated before the commit pass"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn delete_and_insert_share_the_tso_generation() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let cfg = GinConfig::new(3074, IndexId::new(63), None).with_direct_int_doc_id(true);
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let probe = Rc::new(Probe::new(&gin));
    let handle = Handle::Int(42);
    let mut txn = begin(&cluster).await?;
    {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(4)),
          &handle,
          "alpha beta",
        )
        .await?;
    }
    probe.clear();
    {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      let removed = gin
        .delete_at(
          &mut store,
          &handle,
          generation_start(5),
          TimeoutBudget::empty(),
        )
        .await?;
      assert_eq!(removed, Some(42));
      let tombstone_key = gin.key().delta_key(5, "alpha", 0, 42)?;
      assert!(
        probe.put_key_li.borrow().contains(&tombstone_key),
        "the delete tombstone carries the caller's TSO generation"
      );
    }
    assert!(
      gin
        .search(
          &mut TiKvGinStore::new(&mut txn),
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty(),
        )
        .await?
        .is_empty(),
      "a tombstone of a newer generation retires the posting"
    );
    probe.clear();
    {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(6)),
          &handle,
          "alpha beta",
        )
        .await?;
    }
    let live_key = gin.key().delta_key(6, "alpha", 0, 42)?;
    assert!(
      probe.put_key_li.borrow().contains(&live_key),
      "the re-insert carries its own newer TSO generation"
    );
    assert_eq!(
      gin
        .search(
          &mut TiKvGinStore::new(&mut txn),
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty(),
        )
        .await?,
      [42],
      "a re-insert at a newer TSO is never shadowed by an older tombstone"
    );
    gin
      .compact(
        &mut TiKvGinStore::new(&mut txn),
        u64::MAX,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      gin
        .search(
          &mut TiKvGinStore::new(&mut txn),
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty(),
        )
        .await?,
      [42],
      "compaction keeps the newest operation of one document number"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

#[test]
fn delta_chunk_rejects_out_of_range_length_and_trailing_bytes() {
  let mut delta = DeltaChunk::default();
  delta.record(1, 7);
  let raw = delta.encode().expect("encode delta");
  let mut trailing = raw.clone();
  trailing.push(0);
  assert!(
    matches!(
      DeltaChunk::decode(&trailing),
      Err(GinError::CorruptRow("delta dead bitmap"))
    ),
    "a trailing byte after the dead bitmap must be rejected"
  );
  let mut over = raw;
  let live_len = u32::try_from(over.len() - 4).expect("value body length");
  over[1..5].copy_from_slice(&live_len.to_le_bytes());
  assert!(
    matches!(
      DeltaChunk::decode(&over),
      Err(GinError::CorruptRow("delta live length"))
    ),
    "a live length beyond the value body must be rejected"
  );
}

#[test]
fn lexeme_query_reads_only_its_own_delta_span() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let gin = ShardedGin::new(GinConfig::new(3075, IndexId::new(64), None))?;
    let alloc = allocator(&cluster)?;
    let probe = Rc::new(Probe::new(&gin));
    let mut txn = begin(&cluster).await?;
    {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      gin
        .insert_text(&mut store, &alloc, write(), &handle(1), "alpha")
        .await?;
      gin
        .insert_text(&mut store, &alloc, write(), &handle(2), "zeta")
        .await?;
    }
    probe.clear();
    let query = TsQuery::And(vec![TsQuery::lexeme("zeta"), TsQuery::lexeme("alpha")]);
    {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      let _ = gin
        .search(&mut store, &query, TimeoutBudget::empty())
        .await?;
    }
    let zeta_begin = gin.key().delta_lexeme_span("zeta").begin;
    let alpha_begin = gin.key().delta_lexeme_span("alpha").begin;
    let full_begin = gin.key().delta_range().begin;
    let delta_scan_li: Vec<Vec<u8>> = probe
      .scan_li
      .borrow()
      .iter()
      .map(|(begin, _)| begin.clone())
      .filter(|begin| begin.starts_with(&full_begin))
      .collect();
    assert_eq!(
      delta_scan_li.len(),
      2,
      "one exact delta range per query lexeme"
    );
    assert!(
      delta_scan_li.contains(&zeta_begin) && delta_scan_li.contains(&alpha_begin),
      "each lexeme scans exactly its own delta sub-keys"
    );
    assert!(
      !delta_scan_li.contains(&full_begin),
      "no query scans the whole [0x04, 0x05) delta suffix"
    );
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
