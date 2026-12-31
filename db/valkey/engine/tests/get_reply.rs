//! Point-read replies borrow the stored value and match both protocol dialects.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  error::Error,
};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, PipelineOutcome, ReplySink, Session};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::{AbortSource, AbortToken};
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

/// Sizes whose point-read allocation and copy cost is checked.
const SIZES: [usize; 3] = [64, 64 * 1024, 8 * 1024 * 1024];

/// Per-reply output limit lowered so an oversized value is rejected.
const MAX_OUTPUT: usize = 1024 * 1024;

const WRONGTYPE: &[u8] = b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

thread_local! {
  /// Whether the current thread records allocation events.
  static ARMED: Cell<bool> = const { Cell::new(false) };
  /// Allocation events recorded while armed.
  static ALLOC_CNT: Cell<usize> = const { Cell::new(0) };
  /// Allocation bytes requested while armed.
  static ALLOC_BYTES: Cell<usize> = const { Cell::new(0) };
}

/// Forwards to [`System`] while counting allocation events and bytes.
struct CountingAlloc;

fn record_alloc(size: usize) {
  let _ = ARMED.try_with(|armed| {
    if armed.get() {
      let _ = ALLOC_CNT.try_with(|cnt| cnt.set(cnt.get() + 1));
      let _ = ALLOC_BYTES.try_with(|bytes| bytes.set(bytes.get().saturating_add(size)));
    }
  });
}

// SAFETY: every method forwards to `System` with the caller's layout and
// pointer, and the bookkeeping only touches thread-local cells.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record_alloc(layout.size());
    // SAFETY: `layout` is forwarded unchanged to `System`.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record_alloc(layout.size());
    // SAFETY: `layout` is forwarded unchanged to `System`.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: `ptr` and `layout` came from `System`.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record_alloc(new_size);
    // SAFETY: `ptr`, `layout` and `new_size` satisfy the `GlobalAlloc` contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

/// Allocation events and bytes observed during one measured call.
#[derive(Debug)]
struct AllocationCost {
  count: usize,
  bytes: usize,
}

/// Arms this thread's allocation counters for one measured call.
struct AllocationProbe;

impl AllocationProbe {
  fn start() -> Self {
    ALLOC_CNT.with(|cnt| cnt.set(0));
    ALLOC_BYTES.with(|bytes| bytes.set(0));
    ARMED.with(|armed| armed.set(true));
    Self
  }

  fn cost(&self) -> AllocationCost {
    AllocationCost {
      count: ALLOC_CNT.with(Cell::get),
      bytes: ALLOC_BYTES.with(Cell::get),
    }
  }
}

impl Drop for AllocationProbe {
  fn drop(&mut self) {
    ARMED.with(|armed| armed.set(false));
  }
}

fn session(version: RespVersion) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(101),
    user: UserId::new(7),
    generation: 3,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: false,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version,
  }
}

fn packed(tag: u8, body: &[u8], expiry: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + body.len());
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(tag);
  out.extend_from_slice(body);
  out
}

async fn write_raw(store: &MemKvStore, raw_key: &[u8], value: Vec<u8>) -> TestResult {
  let head = ValkeyDbHead::new(OrgId::new(1), 3, VALKEY_SPACE_IDENTITY, 0);
  let key = valkey_meta_key(head, fnv1a64(raw_key).to_be_bytes(), raw_key);
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  TestResult::Ok(())
}

fn set_frame(key: &[u8], value: &[u8]) -> Vec<u8> {
  let mut req = format!("*3\r\n$3\r\nSET\r\n${}\r\n", key.len()).into_bytes();
  req.extend_from_slice(key);
  req.extend_from_slice(format!("\r\n${}\r\n", value.len()).as_bytes());
  req.extend_from_slice(value);
  req.extend_from_slice(b"\r\n");
  req
}

fn bulk_reply(body: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", body.len()).into_bytes();
  out.extend_from_slice(body);
  out.extend_from_slice(b"\r\n");
  out
}

async fn measure_point_read(
  s: &mut Session,
  store: &MemKvStore,
  meter: &Meter,
  raw: &[u8],
  out: &mut LocalBufMut,
  abort: &AbortToken,
) -> Result<(AllocationCost, usize), Box<dyn Error>> {
  let probe = AllocationProbe::start();
  let used = s.pipeline(store, meter, raw, out, abort).await?;
  let cost = probe.cost();
  Ok((cost, used))
}

async fn measure_limited_point_read(
  s: &mut Session,
  store: &MemKvStore,
  meter: &Meter,
  raw: &[u8],
  sink: &mut ReplySink<'_>,
  abort: &AbortToken,
) -> Result<(AllocationCost, PipelineOutcome), Box<dyn Error>> {
  let probe = AllocationProbe::start();
  let outcome = s.pipeline_limited(store, meter, raw, sink, abort).await?;
  let cost = probe.cost();
  Ok((cost, outcome))
}

#[test]
fn point_reads_match_across_protocols_and_sizes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let store = MemKvStore::new();
      let (tx, _rx) = channel_pair(8);
      let meter = Meter::new(tx.sink());
      let mut s = session(version);
      let abort = AbortSource::new();
      let mut out = LocalBufMut::new();
      for size in SIZES {
        let body = vec![b'g'; size];
        let raw = set_frame(b"p:big", &body);
        let used = s
          .pipeline(&store, &meter, &raw, &mut out, &abort.token())
          .await?;
        assert_eq!(used, raw.len());
        assert_eq!(out.as_slice(), b"+OK\r\n");
        out.clear();
        let get = b"GET p:big\r\n";
        let before = store.lookup_cnt();
        let used = s
          .pipeline(&store, &meter, get, &mut out, &abort.token())
          .await?;
        assert_eq!(used, get.len());
        assert_eq!(store.lookup_cnt() - before, 1, "one point lookup per GET");
        assert_eq!(out.as_slice(), bulk_reply(&body).as_slice());
        out.clear();
      }
      write_raw(&store, b"p:old", packed(0, b"old", 1)).await?;
      write_raw(&store, b"p:hash", packed(1, b"h", 0)).await?;
      write_raw(&store, b"p:live", packed(0, b"live", now_ms() + 60_000)).await?;
      let raw = b"GET p:none\r\nGET p:old\r\nGET p:hash\r\nGET p:live\r\n";
      let used = s
        .pipeline(&store, &meter, raw, &mut out, &abort.token())
        .await?;
      assert_eq!(used, raw.len());
      let mut expected = b"$-1\r\n$-1\r\n".to_vec();
      expected.extend_from_slice(WRONGTYPE);
      expected.extend_from_slice(&bulk_reply(b"live"));
      assert_eq!(out.as_slice(), expected.as_slice());
      out.clear();
    }
    TestResult::Ok(())
  })
}

#[test]
fn oversized_point_read_is_rejected_before_encoding() -> TestResult {
  MockRuntime::new()?.block_on(async {
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let store = MemKvStore::new();
      let (tx, _rx) = channel_pair(8);
      let meter = Meter::new(tx.sink());
      let mut s = session(version);
      let abort = AbortSource::new();
      let mut out = LocalBufMut::new();
      for size in SIZES {
        let body = vec![b'o'; size];
        let raw = set_frame(b"p:lim", &body);
        s.pipeline(&store, &meter, &raw, &mut out, &abort.token())
          .await?;
        out.clear();
        let get = b"GET p:lim\r\n";
        let outcome = {
          let mut sink = ReplySink {
            out: &mut out,
            max_output: MAX_OUTPUT,
          };
          s.pipeline_limited(&store, &meter, get, &mut sink, &abort.token())
            .await?
        };
        if size > MAX_OUTPUT {
          assert!(
            matches!(outcome, PipelineOutcome::Oversize),
            "RESP{version:?} accepted {size} bytes"
          );
          assert!(out.is_empty(), "rejected reply left encoded bytes");
        } else {
          assert!(matches!(outcome, PipelineOutcome::Consumed(used) if used == get.len()));
          assert_eq!(out.as_slice(), bulk_reply(&body).as_slice());
        }
        out.clear();
      }
    }
    TestResult::Ok(())
  })
}

#[test]
fn point_read_allocations_scale_only_with_the_stored_value() -> TestResult {
  MockRuntime::new()?.block_on(async {
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let store = MemKvStore::new();
      let (tx, _rx) = channel_pair(8);
      let meter = Meter::new(tx.sink());
      let mut s = session(version);
      let abort = AbortSource::new();
      let miss = b"GET p:non\r\n";
      // Warm the metering bucket so measured calls only touch the reply path.
      let mut warm = LocalBufMut::with_cap(64);
      s.pipeline(&store, &meter, miss, &mut warm, &abort.token())
        .await?;
      for size in SIZES {
        let body = vec![b'a'; size];
        write_raw(&store, b"p:big", packed(0, &body, 0)).await?;
        let hit = b"GET p:big\r\n";
        // Size the send buffer before measuring so only value-length work
        // remains inside the probe.
        let mut out = LocalBufMut::with_cap(bulk_reply(&body).len());
        let (miss_cost, miss_used) =
          measure_point_read(&mut s, &store, &meter, miss, &mut out, &abort.token()).await?;
        assert_eq!(miss_used, miss.len());
        out.clear();
        let before = store.lookup_cnt();
        let (hit_cost, hit_used) =
          measure_point_read(&mut s, &store, &meter, hit, &mut out, &abort.token()).await?;
        assert_eq!(hit_used, hit.len());
        assert_eq!(store.lookup_cnt() - before, 1, "one point lookup per GET");
        assert_eq!(out.as_slice(), bulk_reply(&body).as_slice());
        out.clear();
        assert_eq!(
          hit_cost.count,
          miss_cost.count + 1,
          "RESP{version:?} GET {size} B hit allocated {hit_cost:?} versus miss {miss_cost:?}"
        );
        assert_eq!(
          hit_cost.bytes,
          miss_cost.bytes + size + 9,
          "RESP{version:?} GET {size} B hit allocated {hit_cost:?} versus miss {miss_cost:?}"
        );
        // Keep the per-reply limit equal to the payload size so the framed
        // bulk reply is rejected before encoding at every tested size.
        let limit = size;
        let (miss_limit_cost, miss_limit_outcome) = {
          let mut sink = ReplySink {
            out: &mut out,
            max_output: limit,
          };
          measure_limited_point_read(&mut s, &store, &meter, miss, &mut sink, &abort.token())
            .await?
        };
        assert!(matches!(miss_limit_outcome, PipelineOutcome::Consumed(used) if used == miss.len()));
        out.clear();
        let (oversize_cost, oversize_outcome) = {
          let mut sink = ReplySink {
            out: &mut out,
            max_output: limit,
          };
          measure_limited_point_read(&mut s, &store, &meter, hit, &mut sink, &abort.token())
            .await?
        };
        assert!(
          matches!(oversize_outcome, PipelineOutcome::Oversize),
          "RESP{version:?} accepted {size} B with limit {limit}"
        );
        assert!(out.is_empty(), "rejected reply left encoded bytes");
        assert_eq!(
          oversize_cost.count,
          miss_limit_cost.count + 1,
          "RESP{version:?} oversize GET {size} B allocated {oversize_cost:?} versus miss {miss_limit_cost:?}"
        );
        assert_eq!(
          oversize_cost.bytes,
          miss_limit_cost.bytes + size + 9,
          "RESP{version:?} oversize GET {size} B allocated {oversize_cost:?} versus miss {miss_limit_cost:?}"
        );
      }
    }
    TestResult::Ok(())
  })
}
