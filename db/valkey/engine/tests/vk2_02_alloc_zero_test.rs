//! Allocation and zero-transaction gate for `VK2_02` single-key fast paths (`SET`/`INCR`/`DEL`/`EXISTS`/`TTL`/`HGET`).

use core::cell::Cell;
use std::{
  alloc::{GlobalAlloc, Layout, System},
  error::Error,
  rc::Rc,
};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  KeyRange, KvBatch, KvResult, KvStore, ScanStatus, ShardFence, VersionedVal, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, Meter, PipelineOutcome, PipelineState, ReplySink, ScanCursors, Session,
  tx::{TxLimits, TxState},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static TRACK_ALLOCS: Cell<bool> = const { Cell::new(false) };
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
}

fn record_alloc() {
  let Ok(true) = TRACK_ALLOCS.try_with(Cell::get) else {
    return;
  };
  let Ok(()) = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get().saturating_add(1))) else {
    return;
  };
}

struct CountingAlloc;

#[global_allocator]
static ALLOCATOR: CountingAlloc = CountingAlloc;

// SAFETY: Delegates all allocations to `System` and increments the thread-local counter when armed.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: Caller upholds `GlobalAlloc::dealloc` invariants for pointers allocated via `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` layout invariants; forwarded directly to `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc();
    // SAFETY: Caller upholds `GlobalAlloc::realloc` invariants; forwarded directly to `System`.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[derive(Clone)]
struct CountingKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      begins: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for CountingKv {
  type Txn = MemKvTxn;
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
    self.inner.batch_get(key_li, read_ts, deadline).await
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
    self.begins.set(self.begins.get() + 1);
    self.inner.begin(deadline).await
  }
}

fn new_session() -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation: 1,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: false,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

#[test]
fn vk2_02_fast_path_pipeline_uses_zero_txns_and_zero_read_heap_allocs() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = CountingKv::new();
    let mut sess = new_session();
    let mut cursors = ScanCursors::new();
    let mut tx = TxState::new();
    let limits = TxLimits::default();
    let abort = AbortSource::new().token();
    let (u_tx, _u_rx) = channel_pair(4);
    let meter = Meter::new(u_tx.sink());
    let mut out = LocalBufMut::with_cap(4096);

    let write_and_read_batch = concat!(
      "*3\r\n$3\r\nSET\r\n$4\r\np:k1\r\n$2\r\nv1\r\n",
      "*2\r\n$4\r\nINCR\r\n$5\r\np:ctr\r\n",
      "*2\r\n$6\r\nEXISTS\r\n$4\r\np:k1\r\n",
      "*2\r\n$3\r\nTTL\r\n$4\r\np:k1\r\n",
      "*3\r\n$4\r\nHGET\r\n$4\r\np:h1\r\n$1\r\nf\r\n",
      "*2\r\n$3\r\nDEL\r\n$4\r\np:k1\r\n",
    )
    .as_bytes();

    // Warm once, then verify 0 `KvStore::begin` calls across all 6 hot-path commands.
    for round in 0..4 {
      if round == 1 {
        store.begins.set(0);
      }
      out.clear();
      let mut sink = ReplySink {
        out: &mut out,
        max_output: usize::MAX,
      };
      let mut state = PipelineState {
        cursors: &mut cursors,
        tx: &mut tx,
        limits: &limits,
        abort: &abort,
      };
      let outcome = sess
        .pipeline_with_state(&store, &meter, write_and_read_batch, &mut sink, &mut state)
        .await?;
      assert!(
        matches!(outcome, PipelineOutcome::Consumed(len) if len == write_and_read_batch.len())
      );
    }
    assert_eq!(
      store.begins.get(),
      0,
      "hot-path SET/INCR/DEL/EXISTS/TTL/HGET must not call KvStore::begin"
    );

    // On absent keys (`store.get` returns `None`), pipelined read fast paths + proto decode +
    // reply encoding perform strictly zero heap allocations.
    let read_miss_batch = concat!(
      "*2\r\n$6\r\nEXISTS\r\n$6\r\np:miss\r\n",
      "*2\r\n$3\r\nTTL\r\n$6\r\np:miss\r\n",
      "*3\r\n$4\r\nHGET\r\n$6\r\np:miss\r\n$1\r\nf\r\n",
    )
    .as_bytes();

    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      sess.version = version;
      // Warm read_miss_batch once so thread-local cells and buffers are settled.
      out.clear();
      {
        let mut sink = ReplySink {
          out: &mut out,
          max_output: usize::MAX,
        };
        let mut state = PipelineState {
          cursors: &mut cursors,
          tx: &mut tx,
          limits: &limits,
          abort: &abort,
        };
        let warm_outcome = sess
          .pipeline_with_state(&store, &meter, read_miss_batch, &mut sink, &mut state)
          .await?;
        assert!(
          matches!(warm_outcome, PipelineOutcome::Consumed(len) if len == read_miss_batch.len())
        );
      }

      store.begins.set(0);
      ALLOC_CNT.with(|cnt| cnt.set(0));
      TRACK_ALLOCS.with(|track| track.set(true));
      for _ in 0..8 {
        out.clear();
        let mut sink = ReplySink {
          out: &mut out,
          max_output: usize::MAX,
        };
        let mut state = PipelineState {
          cursors: &mut cursors,
          tx: &mut tx,
          limits: &limits,
          abort: &abort,
        };
        let outcome = sess
          .pipeline_with_state(&store, &meter, read_miss_batch, &mut sink, &mut state)
          .await?;
        assert!(
          matches!(outcome, PipelineOutcome::Consumed(len) if len == read_miss_batch.len())
        );
      }
      TRACK_ALLOCS.with(|track| track.set(false));
      let allocs = ALLOC_CNT.with(Cell::get);
      assert_eq!(store.begins.get(), 0);
      assert_eq!(
        allocs, 0,
        "expected 0 heap allocations on pipelined EXISTS/TTL/HGET fast path ({version:?}), got {allocs}"
      );
    }
    Ok(())
  })
}
