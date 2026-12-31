//! Regression tests for `OS5_23`: `RetryingObj` bounded jittered backoff on transient I/O,
//! zero retry on deterministic errors, `IfAbsent` timeout idempotency verification via `head`,
//! strict ordered sequential WAL uploads, and contiguous prefix durability across cancellation.

use core::{
  cell::RefCell,
  error::Error,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{
  io::{Error as IoError, ErrorKind},
  rc::Rc,
};

use anydb_kv_lsm::{DurabilityMode, LsmCfg, LsmEngine, RetryCfg, RetryingObj};
use anydb_mock_cache::{MockCacheCfg, MockHybridCache};
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, PutMatch, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::PlatDriver;
use hio_exec::sleep;

type TestResult = Result<(), Box<dyn Error>>;

#[derive(Default)]
struct FaultCfg {
  fail_put_io: usize,
  commit_then_io_put: bool,
  fail_get_io: usize,
  fail_range_io: usize,
  fail_list_io: usize,
  fail_head_io: usize,
  fail_delete_io: usize,
  wal_put_delay_ms: u64,
  block_wal_suffix: Option<String>,
  fail_wal_suffix: Option<String>,
  next_err: Option<ObjErr>,
}

#[derive(Default)]
struct FaultCounters {
  put_calls: usize,
  get_calls: usize,
  range_calls: usize,
  list_calls: usize,
  head_calls: usize,
  delete_calls: usize,
  in_flight_wal_puts: usize,
  max_in_flight_wal_puts: usize,
  wal_put_keys: Vec<String>,
}

#[derive(Clone)]
struct InjectObjStore {
  inner: MemObjStore,
  cfg: Rc<RefCell<FaultCfg>>,
  counts: Rc<RefCell<FaultCounters>>,
}

impl InjectObjStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      cfg: Rc::new(RefCell::new(FaultCfg::default())),
      counts: Rc::new(RefCell::new(FaultCounters::default())),
    }
  }
}

struct PendingOnce;

impl Future for PendingOnce {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

struct InFlightGuard(Rc<RefCell<FaultCounters>>);

impl Drop for InFlightGuard {
  fn drop(&mut self) {
    let mut c = self.0.borrow_mut();
    c.in_flight_wal_puts = c.in_flight_wal_puts.saturating_sub(1);
  }
}

impl ObjStreamStore for InjectObjStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.counts.borrow_mut().put_calls += 1;
    if let Some(err) = self.cfg.borrow_mut().next_err.take() {
      return Err(err);
    }

    let commit_then_io = {
      let mut cfg = self.cfg.borrow_mut();
      if cfg.commit_then_io_put {
        cfg.commit_then_io_put = false;
        true
      } else if cfg.fail_put_io > 0 {
        cfg.fail_put_io -= 1;
        return Err(ObjErr::Io(Box::new(IoError::new(
          ErrorKind::TimedOut,
          "injected transient put timeout",
        ))));
      } else {
        false
      }
    };

    let meta = self.inner.put_stream(init, next_chunk).await?;
    if commit_then_io {
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "response lost after remote commit",
      ))));
    }
    Ok(meta)
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

impl ObjStore for InjectObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.counts.borrow_mut().put_calls += 1;
    if let Some(err) = self.cfg.borrow_mut().next_err.take() {
      return Err(err);
    }

    let is_wal = key.as_str().contains("/wal/");
    if is_wal {
      self
        .counts
        .borrow_mut()
        .wal_put_keys
        .push(key.as_str().to_owned());
    }
    let should_fail = is_wal
      && self
        .cfg
        .borrow()
        .fail_wal_suffix
        .as_deref()
        .is_some_and(|suffix| key.as_str().ends_with(suffix));
    if should_fail {
      return Err(ObjErr::Backend(Box::from(
        "injected deterministic wal put failure",
      )));
    }
    let should_cancel = is_wal
      && self
        .cfg
        .borrow()
        .block_wal_suffix
        .as_deref()
        .is_some_and(|suffix| key.as_str().ends_with(suffix));
    if should_cancel {
      PendingOnce.await;
      return Err(ObjErr::Cancelled);
    }

    let delay_ms = if is_wal {
      self.cfg.borrow().wal_put_delay_ms
    } else {
      0
    };
    let _in_flight = if is_wal {
      let mut c = self.counts.borrow_mut();
      c.in_flight_wal_puts += 1;
      c.max_in_flight_wal_puts = c.max_in_flight_wal_puts.max(c.in_flight_wal_puts);
      Some(InFlightGuard(Rc::clone(&self.counts)))
    } else {
      None
    };

    if delay_ms > 0 {
      sleep(Duration::from_millis(delay_ms)).await;
    }

    let commit_then_io = {
      let mut cfg = self.cfg.borrow_mut();
      if cfg.commit_then_io_put {
        cfg.commit_then_io_put = false;
        true
      } else if cfg.fail_put_io > 0 {
        cfg.fail_put_io -= 1;
        return Err(ObjErr::Io(Box::new(IoError::new(
          ErrorKind::TimedOut,
          "injected transient put timeout",
        ))));
      } else {
        false
      }
    };

    let meta = self.inner.put(key, data, cond).await?;
    if commit_then_io {
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "response lost after remote commit",
      ))));
    }
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.counts.borrow_mut().get_calls += 1;
    if let Some(err) = self.cfg.borrow_mut().next_err.take() {
      return Err(err);
    }
    if self.cfg.borrow().fail_get_io > 0 {
      self.cfg.borrow_mut().fail_get_io -= 1;
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::ConnectionReset,
        "injected transient get failure",
      ))));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.counts.borrow_mut().range_calls += 1;
    if let Some(err) = self.cfg.borrow_mut().next_err.take() {
      return Err(err);
    }
    if self.cfg.borrow().fail_range_io > 0 {
      self.cfg.borrow_mut().fail_range_io -= 1;
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "injected transient range failure",
      ))));
    }
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.counts.borrow_mut().head_calls += 1;
    if self.cfg.borrow().fail_head_io > 0 {
      self.cfg.borrow_mut().fail_head_io -= 1;
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "injected transient head failure",
      ))));
    }
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.counts.borrow_mut().delete_calls += 1;
    if self.cfg.borrow().fail_delete_io > 0 {
      self.cfg.borrow_mut().fail_delete_io -= 1;
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "injected transient delete failure",
      ))));
    }
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.counts.borrow_mut().list_calls += 1;
    if let Some(err) = self.cfg.borrow_mut().next_err.take() {
      return Err(err);
    }
    if self.cfg.borrow().fail_list_io > 0 {
      self.cfg.borrow_mut().fail_list_io -= 1;
      return Err(ObjErr::Io(Box::new(IoError::new(
        ErrorKind::TimedOut,
        "injected transient list failure",
      ))));
    }
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

fn mock_cache() -> MockHybridCache {
  MockHybridCache::new(MockCacheCfg {
    mem_cap_byte: 4 * 1024 * 1024,
    disk_cap_byte: 8 * 1024 * 1024,
    default_retry_ms: 5,
  })
}

#[hio::test]
async fn os5_23_retrying_obj_retries_io_and_never_retries_deterministic_errors() -> TestResult {
  let raw = InjectObjStore::new();
  let retrying = RetryingObj::with_cfg(
    raw.clone(),
    RetryCfg {
      max_attempts: 4,
      base_backoff_ms: 1,
      max_backoff_ms: 8,
    },
  );
  let key = ObjKey::parse("shard/1/obj/retry_check")?;
  raw.cfg.borrow_mut().fail_put_io = 2;
  let put_meta = retrying
    .put(
      &key,
      b"hello-world",
      PutCond::fence("shard:1", Epoch(1)).with_match(PutMatch::IfAbsent),
    )
    .await?;
  assert_eq!(put_meta.size_byte, 11);
  assert_eq!(raw.counts.borrow().put_calls, 3);

  raw.cfg.borrow_mut().fail_get_io = 2;
  let got = retrying.get(&key).await?;
  assert_eq!(got.data, b"hello-world");
  assert_eq!(raw.counts.borrow().get_calls, 3);

  raw.cfg.borrow_mut().fail_range_io = 2;
  let sliced = retrying
    .range_read(&key, RangeSpec { off: 6, len: 5 })
    .await?;
  assert_eq!(sliced, b"world");
  assert_eq!(raw.counts.borrow().range_calls, 3);

  raw.cfg.borrow_mut().fail_list_io = 2;
  let listed = retrying
    .list_page(&ListPageReq {
      prefix: Box::from("shard/1/obj/"),
      start_after: None,
      limit: 10,
    })
    .await?;
  assert_eq!(listed.item_li.len(), 1);
  assert_eq!(raw.counts.borrow().list_calls, 3);

  // StaleEpoch, Corrupt, InvalidArg, and generic Backend must never retry.
  raw.counts.borrow_mut().get_calls = 0;
  raw.cfg.borrow_mut().next_err = Some(ObjErr::StaleEpoch {
    expected: Epoch(5),
    actual: Epoch(1),
  });
  assert!(matches!(
    retrying.get(&key).await,
    Err(ObjErr::StaleEpoch { .. })
  ));
  assert_eq!(raw.counts.borrow().get_calls, 1);

  raw.counts.borrow_mut().range_calls = 0;
  raw.cfg.borrow_mut().next_err = Some(ObjErr::Corrupt {
    expected: 11,
    actual: 22,
  });
  assert!(matches!(
    retrying
      .range_read(&key, RangeSpec { off: 0, len: 4 })
      .await,
    Err(ObjErr::Corrupt { .. })
  ));
  assert_eq!(raw.counts.borrow().range_calls, 1);

  // Transport and availability variants retry, while Backend text is never matched.
  for err in [
    ObjErr::PeerDraining,
    ObjErr::RpcTransport(Box::from("connection reset")),
    ObjErr::RpcTransient("overload"),
    ObjErr::QuorumUnavailable("quorum"),
    ObjErr::UnresolvedPrepare("prepare"),
  ] {
    raw.counts.borrow_mut().get_calls = 0;
    raw.cfg.borrow_mut().next_err = Some(err);
    assert_eq!(retrying.get(&key).await?.data, b"hello-world");
    assert_eq!(raw.counts.borrow().get_calls, 2);
  }
  raw.counts.borrow_mut().get_calls = 0;
  raw.cfg.borrow_mut().next_err = Some(ObjErr::Backend(Box::from(
    "transient timeout: connection reset unavailable",
  )));
  assert!(matches!(retrying.get(&key).await, Err(ObjErr::Backend(_))));
  assert_eq!(raw.counts.borrow().get_calls, 1);

  // Verify LsmEngine automatically recovers from 2x transient ObjErr::Io across open/put/flush/get.
  let eng_obj = InjectObjStore::new();
  let mut cfg = LsmCfg::new(23, Epoch(1));
  cfg.durability = DurabilityMode::SyncWal;
  let engine: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, eng_obj.clone(), mock_cache()).await?;
  eng_obj.cfg.borrow_mut().fail_put_io = 2;
  assert_eq!(engine.put(b"k1".to_vec(), b"v1".to_vec()).await?, 1);

  eng_obj.cfg.borrow_mut().fail_put_io = 2;
  let sst = engine.flush().await?;
  assert!(sst.is_some());

  let cold_engine: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> = {
    eng_obj.cfg.borrow_mut().fail_list_io = 2;
    eng_obj.cfg.borrow_mut().fail_get_io = 1;
    LsmEngine::open_with_cache(LsmCfg::new(23, Epoch(2)), eng_obj.clone(), mock_cache()).await?
  };
  eng_obj.cfg.borrow_mut().fail_range_io = 2;
  assert_eq!(cold_engine.get(b"k1").await?, Some(b"v1".to_vec()));
  Ok(())
}

#[hio::test]
async fn os5_23_if_absent_timeout_reentry_verifies_head_idempotently() -> TestResult {
  let raw = InjectObjStore::new();
  let retrying = RetryingObj::with_cfg(
    raw.clone(),
    RetryCfg {
      max_attempts: 4,
      base_backoff_ms: 1,
      max_backoff_ms: 8,
    },
  );
  let key = ObjKey::parse("shard/2/sst/00000000000000000001")?;
  raw.cfg.borrow_mut().commit_then_io_put = true;

  let meta = retrying
    .put(
      &key,
      b"sst-payload-bytes",
      PutCond::fence("shard:2", Epoch(1)).with_match(PutMatch::IfAbsent),
    )
    .await?;
  assert_eq!(meta.size_byte, 17);
  assert_eq!(raw.counts.borrow().put_calls, 2);
  assert_eq!(raw.counts.borrow().head_calls, 1);

  // If remote payload differs on AlreadyExists after a transient Io error, reject as AlreadyExists.
  let diff_key = ObjKey::parse("shard/2/sst/00000000000000000002")?;
  raw
    .inner
    .put(
      &diff_key,
      b"existing-other-data",
      PutCond::fence("shard:2", Epoch(1)).with_match(PutMatch::IfAbsent),
    )
    .await?;
  raw.cfg.borrow_mut().fail_put_io = 1;
  let err = retrying
    .put(
      &diff_key,
      b"new-different-bytes",
      PutCond::fence("shard:2", Epoch(1)).with_match(PutMatch::IfAbsent),
    )
    .await;
  assert!(matches!(err, Err(ObjErr::AlreadyExists)));

  // End-to-end LsmEngine WAL + SST timeout re-entry keeps sequence numbers intact.
  let lsm_obj = InjectObjStore::new();
  let mut cfg = LsmCfg::new(24, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  let engine: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, lsm_obj.clone(), mock_cache()).await?;
  assert_eq!(engine.put(b"a".to_vec(), b"1".to_vec()).await?, 1);
  lsm_obj.cfg.borrow_mut().commit_then_io_put = true;
  assert_eq!(engine.flush_wal().await?, Some(1));
  assert!(lsm_obj.counts.borrow().head_calls >= 1);

  lsm_obj.cfg.borrow_mut().commit_then_io_put = true;
  assert!(engine.flush().await?.is_some());

  let reopened: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(LsmCfg::new(24, Epoch(2)), lsm_obj, mock_cache()).await?;
  assert_eq!(reopened.get(b"a").await?, Some(b"1".to_vec()));
  assert_eq!(reopened.next_seq(), 2);
  Ok(())
}

#[hio::test]
async fn os5_23_eight_wal_segments_upload_serially_and_abort_on_failure() -> TestResult {
  // Part A: 8 segments upload strictly sequentially in ascending order with max_in_flight == 1.
  let obj = InjectObjStore::new();
  let mut cfg = LsmCfg::new(25, Epoch(1));
  cfg.durability = DurabilityMode::AsyncBatch;
  cfg.wal_group_max_bytes = 64;
  let engine: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg, obj.clone(), mock_cache()).await?;
  obj.counts.borrow_mut().put_calls = 0;

  for i in 1_u64..=8 {
    let k = format!("k_{i:02}").into_bytes();
    let v = vec![b'v'; 72];
    assert_eq!(engine.put(k, v).await?, i);
  }

  obj.cfg.borrow_mut().wal_put_delay_ms = 5;
  let flushed = engine.flush_wal().await?;
  assert_eq!(flushed, Some(8));
  assert_eq!(obj.counts.borrow().put_calls, 8);
  assert_eq!(
    obj.counts.borrow().max_in_flight_wal_puts,
    1,
    "expected strict serial WAL upload (max_in_flight == 1), got {}",
    obj.counts.borrow().max_in_flight_wal_puts
  );
  let expected_keys: Vec<String> = (1_u64..=8)
    .map(|i| format!("shard/25/wal/{i:020}"))
    .collect();
  assert_eq!(obj.counts.borrow().wal_put_keys, expected_keys);

  // Part B: deterministic failure on segment 2 aborts immediately so segments 3 and 4 never upload.
  let obj_fail = InjectObjStore::new();
  let mut cfg_fail = LsmCfg::new(27, Epoch(1));
  cfg_fail.durability = DurabilityMode::AsyncBatch;
  cfg_fail.wal_group_max_bytes = 64;
  let eng_fail: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg_fail, obj_fail.clone(), mock_cache()).await?;
  for i in 1_u64..=4 {
    assert_eq!(
      eng_fail
        .put(format!("f_{i}").into_bytes(), vec![b'f'; 72])
        .await?,
      i
    );
  }
  obj_fail.cfg.borrow_mut().fail_wal_suffix = Some(format!("{:020}", 2));
  assert!(eng_fail.flush_wal().await.is_err());
  assert_eq!(
    obj_fail.counts.borrow().wal_put_keys,
    vec![
      format!("shard/27/wal/{:020}", 1),
      format!("shard/27/wal/{:020}", 2),
    ]
  );
  let fail_window = eng_fail.list_wal_window_meta().await?;
  assert_eq!(fail_window.durable_wal_seq, 1);
  let fail_pending: Vec<u64> = fail_window.pending_li.iter().map(|r| r.seq).collect();
  assert_eq!(fail_pending, vec![2, 3, 4]);
  obj_fail.cfg.borrow_mut().fail_wal_suffix = None;
  assert_eq!(eng_fail.flush_wal().await?, Some(4));
  let reopened_fail: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(LsmCfg::new(27, Epoch(2)), obj_fail, mock_cache()).await?;
  assert_eq!(reopened_fail.next_seq(), 5);

  // Part C: 4 queued segments where seg 2 (`00000000000000000002`) stalls; cancelling flush_wal
  // leaves durable_wal_seq strictly at contiguous prefix `1` and never launches segments 3 or 4.
  let obj2 = InjectObjStore::new();
  let mut cfg2 = LsmCfg::new(26, Epoch(1));
  cfg2.durability = DurabilityMode::AsyncBatch;
  cfg2.wal_group_max_bytes = 64;
  let eng2: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(cfg2, obj2.clone(), mock_cache()).await?;

  for i in 1_u64..=4 {
    assert_eq!(
      eng2
        .put(format!("p_{i}").into_bytes(), vec![b'p'; 72])
        .await?,
      i
    );
  }
  obj2.cfg.borrow_mut().block_wal_suffix = Some(format!("{:020}", 2));
  {
    let flush_fut = eng2.flush_wal();
    let mut pinned = pin!(flush_fut);
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    assert!(pinned.as_mut().poll(&mut cx).is_pending());
    // Dropping `pinned` cancels while segment 2 is stalled before segments 3 and 4 launch.
  }

  let window = eng2.list_wal_window_meta().await?;
  assert_eq!(window.durable_wal_seq, 1);
  // Ensure cancelled flush left segments 2..=4 buffered in pending_li without skipping seq 2.
  let pending_seqs: Vec<u64> = window.pending_li.iter().map(|r| r.seq).collect();
  assert_eq!(pending_seqs, vec![2, 3, 4]);
  assert_eq!(
    obj2.counts.borrow().wal_put_keys,
    vec![
      format!("shard/26/wal/{:020}", 1),
      format!("shard/26/wal/{:020}", 2),
    ]
  );

  obj2.cfg.borrow_mut().block_wal_suffix = None;
  assert_eq!(eng2.flush_wal().await?, Some(4));
  let reopened: LsmEngine<InjectObjStore, PlatDriver, MockHybridCache> =
    LsmEngine::open_with_cache(LsmCfg::new(26, Epoch(2)), obj2, mock_cache()).await?;
  assert_eq!(reopened.next_seq(), 5);
  assert_eq!(reopened.get(b"p_1").await?, Some(vec![b'p'; 72]));
  assert_eq!(reopened.get(b"p_2").await?, Some(vec![b'p'; 72]));
  assert_eq!(reopened.get(b"p_4").await?, Some(vec![b'p'; 72]));
  Ok(())
}
