//! r4c3a regressions: append-only hot-lexeme deltas, one TSO clock for insert
//! and delete, strict delta decoding and per-lexeme delta reads.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{IndexId, TimeoutBudget};
use anydb_fts::{
  KvPair,
  codec::{CODEC_ELIAS_FANO, DELTA_DELETE, DELTA_INSERT, ROW_VERSION, encode_chunk},
  error::{Error as GinError, Result as GinResult},
  gin::{ShardedGin, query::EvalOp},
  key::GinConfig,
  store::{GinStore, KvGinStore, SCAN_PAGE},
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::WriteCond;
use anydb_store::SqlTxn;
use eliasfano::EliasFano;
use fts_kernel::TsQuery;
use hio::MockRuntime;
use roaring::RoaringBitmap;

use crate::support::{
  TestError, allocator, begin, generation_start, gin, handle, run, search_int_handle_li, write,
  write_at,
};

/// One recorded scan bound.
type ScanBound = (Vec<u8>, Option<Vec<u8>>);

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
  truncate_batch: Cell<bool>,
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
      truncate_batch: Cell::new(false),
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
  inner: KvGinStore<'a, ScopedMemKvStore>,
  /// Shared access log.
  probe: Rc<Probe>,
}

impl<'a> ProbeStore<'a> {
  fn new(txn: &'a mut SqlTxn<ScopedMemKvStore>, probe: Rc<Probe>) -> Self {
    Self {
      inner: KvGinStore::new(txn),
      probe,
    }
  }
}

impl GinStore for ProbeStore<'_> {
  async fn get(&mut self, key: &[u8], budget: TimeoutBudget) -> GinResult<Option<Vec<u8>>> {
    self.probe.get_key_li.borrow_mut().push(key.to_vec());
    self.inner.get(key, budget).await
  }

  async fn batch_get(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> GinResult<Vec<Option<Vec<u8>>>> {
    self
      .probe
      .batch_call_cnt
      .set(self.probe.batch_call_cnt.get() + 1);
    self
      .probe
      .batch_key_li
      .borrow_mut()
      .extend_from_slice(key_li);
    let mut result = self.inner.batch_get(key_li, budget).await?;
    if self.probe.truncate_batch.get() {
      result.pop();
    }
    Ok(result)
  }

  async fn put(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.probe.put_key_li.borrow_mut().push(key.to_vec());
    self.inner.put(key, value, budget).await
  }

  async fn put_fresh(&mut self, key: &[u8], value: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.probe.put_key_li.borrow_mut().push(key.to_vec());
    self.inner.put_fresh(key, value, budget).await
  }

  async fn prewarm_before_put(
    &mut self,
    key_li: &[Vec<u8>],
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.inner.prewarm_before_put(key_li, budget).await
  }

  async fn put_with_cond(
    &mut self,
    key: &[u8],
    value: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.probe.put_key_li.borrow_mut().push(key.to_vec());
    self.inner.put_with_cond(key, value, cond, budget).await
  }

  async fn delete(&mut self, key: &[u8], budget: TimeoutBudget) -> GinResult<()> {
    self.inner.delete(key, budget).await
  }

  async fn delete_with_cond(
    &mut self,
    key: &[u8],
    cond: WriteCond,
    budget: TimeoutBudget,
  ) -> GinResult<()> {
    self.inner.delete_with_cond(key, cond, budget).await
  }

  async fn scan(
    &mut self,
    begin: &[u8],
    end: Option<&[u8]>,
    limit: u32,
    budget: TimeoutBudget,
  ) -> GinResult<Vec<KvPair>> {
    self
      .probe
      .scan_li
      .borrow_mut()
      .push((begin.to_vec(), end.map(<[u8]>::to_vec)));
    self.inner.scan(begin, end, limit, budget).await
  }
}

#[test]
fn concurrent_hot_lexeme_writers_append_private_rows() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6144, IndexId::new(61)))?;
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
        &mut KvGinStore::new(&mut txn),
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
  }))?;
  Ok(())
}

#[test]
fn multi_lexeme_update_uses_one_batched_read_and_one_commit_pass() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6145, IndexId::new(62)))?;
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
  }))?;
  Ok(())
}

#[test]
fn delete_and_insert_share_the_tso_generation() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let cfg = GinConfig::new(6146, IndexId::new(63));
    let gin = ShardedGin::new(cfg)?;
    let alloc = allocator(&cluster)?;
    let probe = Rc::new(Probe::new(&gin));
    let handle = Handle::Int(42);
    let mut txn = begin(&cluster).await?;
    let doc_id = {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(4), TimeoutBudget::empty()),
          &handle,
          "alpha beta",
        )
        .await?
    };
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
      assert_eq!(removed, Some(doc_id));
      let tombstone_key = gin.key().delta_key(5, "alpha", 0, u32::try_from(doc_id)?)?;
      assert!(
        probe.put_key_li.borrow().contains(&tombstone_key),
        "the delete tombstone carries the caller's TSO generation"
      );
    }
    assert!(
      gin
        .search(
          &mut KvGinStore::new(&mut txn),
          &TsQuery::lexeme("alpha"),
          TimeoutBudget::empty(),
        )
        .await?
        .is_empty(),
      "a tombstone of a newer generation retires the posting"
    );
    probe.clear();
    let new_doc_id = {
      let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
      gin
        .insert_text(
          &mut store,
          &alloc,
          write_at(generation_start(6), TimeoutBudget::empty()),
          &handle,
          "alpha beta",
        )
        .await?
    };
    let live_key = gin
      .key()
      .delta_key(6, "alpha", 0, u32::try_from(new_doc_id)?)?;
    assert!(
      probe.put_key_li.borrow().contains(&live_key),
      "the re-insert carries its own newer TSO generation"
    );
    assert_eq!(
      search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [42],
      "a re-insert at a newer TSO is never shadowed by an older tombstone"
    );
    gin
      .compact_page_li(
        &mut KvGinStore::new(&mut txn),
        u64::MAX,
        u32::MAX,
        None,
        TimeoutBudget::empty(),
      )
      .await?;
    assert_eq!(
      search_int_handle_li(&gin, &mut txn, &TsQuery::lexeme("alpha")).await?,
      [42],
      "compaction keeps the newest operation of one document number"
    );
    Ok::<(), TestError>(())
  }))?;
  Ok(())
}

#[test]
fn lexeme_query_reads_only_its_own_delta_span() -> Result<(), TestError> {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let gin = ShardedGin::new(GinConfig::new(6147, IndexId::new(64)))?;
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
  }))?;
  Ok(())
}

#[test]
fn prefix_merges_escaped_term_and_generations_across_pages() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = gin(951)?;
    let mut txn = begin(&cluster).await?;
    let budget = TimeoutBudget::empty();
    let probe = Rc::new(Probe::new(&gin));
    let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
    let key = gin.key();
    let bitmap = encode_chunk(&RoaringBitmap::from_iter([12, 13]))?;
    for term in ["aa", "aa\0", "aa\u{1}", "aab"] {
      store.put(&key.chunk_key(term, 0)?, &bitmap, budget).await?;
      store
        .put(&key.delta_key(3, term, 0, 12)?, &[DELTA_DELETE], budget)
        .await?;
    }
    // A tombstone must not remove a hit in another term. Under `ordkey`,
    // the unextended term sorts strictly before its zero-byte extension.
    store
      .put(&key.delta_key(3, "aa", 0, 13)?, &[DELTA_DELETE], budget)
      .await?;
    store
      .put(&key.delta_key(4, "aa\0", 0, 20)?, &[DELTA_INSERT], budget)
      .await?;
    for n in 0..=SCAN_PAGE {
      store
        .put(&key.delta_key(1, "aaz", 1, n)?, &[DELTA_INSERT], budget)
        .await?;
    }
    store
      .put(&key.delta_key(2, "aaz", 1, 0)?, &[DELTA_DELETE], budget)
      .await?;
    let result = gin.prefix_doc_set(&mut store, "aa", budget).await?;
    assert_eq!(result.len(), u64::from(SCAN_PAGE) + 2);
    assert!(result.contains(13) && result.contains(20));
    assert!(!result.contains(12) && !result.contains(65536));
    assert_eq!(probe.scan_li.borrow().len(), 3);
    Ok(())
  })
}

#[test]
fn sparse_intersection_matches_bitmap_with_delta_and_rejects_bad_tail() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = gin(952)?;
    let key = gin.key();
    let mut txn = begin(&cluster).await?;
    let mut store = KvGinStore::new(&mut txn);
    let budget = TimeoutBudget::empty();
    let mut sparse: RoaringBitmap = (0..2048).map(|i| i * 32 + 3).collect();
    let encoded = encode_chunk(&sparse)?;
    assert_eq!(encoded[1], CODEC_ELIAS_FANO);
    store
      .put(&key.chunk_key("right", 0)?, &encoded, budget)
      .await?;
    for (offset, op) in [(3, DELTA_DELETE), (7, DELTA_INSERT), (11, DELTA_INSERT)] {
      store
        .put(&key.delta_key(2, "right", 0, offset)?, &[op], budget)
        .await?;
    }
    sparse.remove(3);
    sparse.insert(7);
    sparse.insert(11);
    let program = [
      EvalOp::Lexeme("left"),
      EvalOp::Lexeme("right"),
      EvalOp::Intersect(2),
    ];
    for step in [1, 16, 32, 64, 256, 8192] {
      let mut left: RoaringBitmap = (3..65536).step_by(step).collect();
      left.insert(7);
      left.remove(11);
      left.insert(65535);
      store
        .put(&key.chunk_key("left", 0)?, &encode_chunk(&left)?, budget)
        .await?;
      let result = gin.eval_program(&mut store, &program, budget).await?;
      let expected: Vec<_> = (&left & &sparse).iter().map(u64::from).collect();
      assert_eq!(result.iter().collect::<Vec<_>>(), expected, "step {step}");
    }
    let mut invalid = vec![ROW_VERSION, CODEC_ELIAS_FANO];
    EliasFano::from_sorted(&[3, 7, 65536])?.encode_to(&mut invalid);
    store
      .put(&key.chunk_key("right", 0)?, &invalid, budget)
      .await?;
    assert!(matches!(
      gin.eval_program(&mut store, &program, budget).await,
      Err(GinError::CorruptRow(_))
    ));
    Ok(())
  })
}

#[test]
fn intersection_keeps_batch_alignment_and_postfix_suffix() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = gin(953)?;
    let mut txn = begin(&cluster).await?;
    let probe = Rc::new(Probe::new(&gin));
    let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
    let budget = TimeoutBudget::empty();
    let bitmap = encode_chunk(&RoaringBitmap::from_iter([1]))?;
    for shard in 0..=u64::from(SCAN_PAGE) {
      store
        .put(&gin.key().chunk_key("left", shard)?, &bitmap, budget)
        .await?;
    }
    store
      .put(
        &gin.key().delta_key(1, "right", u64::from(SCAN_PAGE), 1)?,
        &[DELTA_INSERT],
        budget,
      )
      .await?;
    store
      .put(
        &gin.key().delta_key(1, "first", 0, 2)?,
        &[DELTA_INSERT],
        budget,
      )
      .await?;
    let program = [
      EvalOp::Lexeme("first"),
      EvalOp::Lexeme("left"),
      EvalOp::Lexeme("right"),
      EvalOp::Intersect(2),
      EvalOp::Union(2),
    ];
    let result = gin.eval_program(&mut store, &program, budget).await?;
    assert_eq!(
      result.iter().collect::<Vec<_>>(),
      [2, u64::from(SCAN_PAGE) * 65536 + 1]
    );
    assert_eq!(probe.batch_call_cnt.get(), 2);
    probe.truncate_batch.set(true);
    assert!(matches!(
      gin.eval_program(&mut store, &program, budget).await,
      Err(GinError::BatchSize { .. })
    ));
    Ok(())
  })
}

#[test]
fn mixed_conjunction_probes_first_and_skips_only_its_own_prefix() -> Result<(), TestError> {
  run(async || {
    let cluster = MockKvCluster::new();
    let gin = gin(954)?;
    let mut txn = begin(&cluster).await?;
    let probe = Rc::new(Probe::new(&gin));
    let mut store = ProbeStore::new(&mut txn, Rc::clone(&probe));
    let budget = TimeoutBudget::empty();
    for (term, doc) in [("left", 7), ("right", 9), ("other", 19), ("wide", 7)] {
      store
        .put(
          &gin.key().delta_key(1, term, 0, doc)?,
          &[DELTA_INSERT],
          budget,
        )
        .await?;
    }
    let query = (TsQuery::prefix("wi") & TsQuery::lexeme("left") & TsQuery::lexeme("right"))
      | TsQuery::lexeme("other");
    assert_eq!(gin.search(&mut store, &query, budget).await?, [19]);
    assert_eq!(probe.batch_call_cnt.get(), 1);
    assert_eq!(probe.scan_li.borrow().len(), 5);
    store
      .put(
        &gin.key().delta_key(1, "right", 0, 7)?,
        &[DELTA_INSERT],
        budget,
      )
      .await?;
    probe.clear();
    assert_eq!(gin.search(&mut store, &query, budget).await?, [7, 19]);
    assert_eq!(probe.scan_li.borrow().len(), 7);
    for target in [0, 1, 3] {
      let invalid = [EvalOp::Empty, EvalOp::SkipIfEmpty(target)];
      assert!(matches!(
        gin.eval_program(&mut store, &invalid, budget).await,
        Err(GinError::InvalidQuery)
      ));
    }
    Ok(())
  })
}
