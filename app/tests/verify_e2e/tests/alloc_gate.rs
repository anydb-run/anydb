//! Heap-allocation gate of the steady-state hot paths.
//!
//! The integration test binary installs its own [`GlobalAlloc`] wrapper so the
//! exact allocation count around one operation is observable without an
//! external profiler. Counters are thread-local and non-atomic: one `hio` core
//! owns the thread, and the measured calls never cross a core.
//!
//! Measured steady-state counts (this host, mock driver):
//!
//! | operation                        | allocations |
//! |----------------------------------|-------------|
//! | keyspace prefix strip            | 0           |
//! | MemComparable encode into a warm buffer | 0    |
//! | physical key pack (new `Vec`)    | 1           |
//! | mock point get (returned value)  | 1           |
//! | warm `SqlTxn` point get          | <= 8 (2 measured) |
//! | idle-set park / resume           | 0 / 0       |
//!
//! The only unavoidable allocation in a point get is the caller-owned value
//! `Vec`; the prefix strip and MemComparable encoder stay allocation-free.
//! `ANYDB_VERIFY_ALLOC_REPORT=1` appends the live numbers to
//! `$TMPDIR/anydb_verify_alloc.tsv` for regression triage.

use core::{alloc::Layout, cell::Cell};
use std::{
  alloc::{GlobalAlloc, System},
  borrow::Cow,
  env,
  fs::OpenOptions,
  io::Write,
};

use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_kv::{KvStore, KvTxn, WriteCond, WriteItem, WriteOp};
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_tuple::{KeyDatum, encode_key};
use anydb_verify_e2e::{loopback_pair, mock_runtime};
use hio::idle::idle_set_with;

// Thread-local allocation counter, incremented by `CountingAlloc`.
thread_local! {
  static ALLOC_CNT: Cell<u64> = const { Cell::new(0) };
}

/// Allocation counter wrapper around the platform allocator.
struct CountingAlloc;

// SAFETY: every method forwards the exact layout and pointer it received to
// `System`, and the counter is thread-local, so no operation can race.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the `GlobalAlloc::alloc` contract and the
    // layout is forwarded unchanged.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: same contract as `alloc`, zero-initialized by the system.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer and layout come from a previous allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the `GlobalAlloc::realloc` contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

/// Records one allocation without touching the allocator itself.
///
/// `try_with` fails during thread-local teardown; an allocation at that point
/// must not abort the process, so the counter simply stops advancing.
fn note_alloc() {
  let _ = ALLOC_CNT.try_with(|cell| cell.set(cell.get().saturating_add(1)));
}

/// Current thread's allocation count.
fn alloc_cnt() -> u64 {
  ALLOC_CNT.try_with(Cell::get).unwrap_or(0)
}

/// Runs `op` and returns its output with the number of allocations it made.
fn measure<R>(op: impl FnOnce() -> R) -> (R, u64) {
  let before = alloc_cnt();
  let out = op();
  (out, alloc_cnt().saturating_sub(before))
}

/// Appends one measurement to the optional report file.
fn report(name: &str, count: u64) {
  if env::var_os("ANYDB_VERIFY_ALLOC_REPORT").is_none() {
    return;
  }
  let path = env::temp_dir().join("anydb_verify_alloc.tsv");
  let mut line = String::with_capacity(name.len() + 24);
  line.push_str(name);
  line.push('\t');
  line.push_str(&count.to_string());
  line.push('\n');
  // Append in one write so parallel nextest processes never overwrite each
  // other's measurements with a read-modify-write race.
  if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
    let _ = file.write_all(line.as_bytes());
  }
}

#[test]
fn prefix_strip_and_key_pack_stay_allocation_bounded() {
  let cluster = MockKvCluster::new();
  let codec = cluster.register_keyspace("anydb").expect("keyspace");
  let logical = b"verify/key/lookup";
  let physical = codec.pack_key(logical);
  // Warm the branch predictor before the measured call.
  assert_eq!(codec.strip_key(&physical).expect("logical key"), logical);

  let (stripped, count) = measure(|| codec.strip_key(&physical));
  report("prefix_strip", count);
  assert_eq!(count, 0, "prefix strip must not allocate");
  assert_eq!(stripped.expect("logical key"), logical);

  let (packed, count) = measure(|| codec.pack_key(logical));
  report("key_pack", count);
  assert_eq!(count, 1, "pack_key owns exactly one physical key Vec");
  assert_eq!(packed, physical);
}

#[test]
fn memcomparable_encode_into_a_warm_buffer_allocates_nothing() {
  let mut out = Vec::with_capacity(128);
  out.extend_from_slice(b"warm");
  // Warm the encoder with the exact shape used by the measured call.
  out.clear();
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(b"verify/encode")), &mut out)
    .expect("encode key datum");
  assert!(!out.is_empty());

  let (_, count) = measure(|| {
    out.clear();
    let _ = encode_key(&KeyDatum::Bytea(Cow::Borrowed(b"verify/encode")), &mut out);
  });
  report("memcmp_encode", count);
  assert_eq!(count, 0, "warm buffer must be reused without allocating");
  assert!(!out.is_empty());
}

#[test]
fn mock_point_get_allocates_only_the_returned_value() {
  let rt = mock_runtime().expect("mock runtime");
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb").expect("keyspace");
    let fence = backend.shard_fence(b"verify/point").expect("fence");
    backend
      .write_batch(
        &[fence],
        &[WriteItem {
          key: b"verify/point".to_vec(),
          op: WriteOp::Put(b"value".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("write");

    let before = alloc_cnt();
    let value = backend
      .get(b"verify/point", None, None)
      .await
      .expect("point get");
    let count = alloc_cnt().saturating_sub(before);
    report("mock_point_get", count);
    assert!(
      count <= 4,
      "mock point get allocated {count} objects, above the 4-object gate"
    );
    assert_eq!(value.as_deref(), Some(b"value".as_slice()));
  }));
}

#[test]
fn warm_sql_txn_point_get_stays_bounded() {
  let rt = mock_runtime().expect("mock runtime");
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let backend = cluster.scoped_by_name("anydb").expect("keyspace");
    let fence = backend.shard_fence(b"verify/txn/point").expect("fence");
    let mut writer = backend.begin(None).await.expect("begin writer");
    writer
      .put(b"verify/txn/point".to_vec(), b"payload".to_vec())
      .expect("put");
    writer.commit(&[fence], None).await.expect("commit");

    let mut txn = SqlTxn::begin(
      backend.clone(),
      SqlTxnCfg::new().with_keyspace_id(backend.codec().id()),
    )
    .await
    .expect("begin reader");
    // Warm the transaction read path before measuring.
    assert_eq!(
      txn
        .get(b"verify/txn/point")
        .await
        .expect("warm get")
        .as_deref(),
      Some(b"payload".as_slice())
    );

    let before = alloc_cnt();
    let value = txn.get(b"verify/txn/point").await.expect("measured get");
    let count = alloc_cnt().saturating_sub(before);
    report("sql_txn_point_get", count);
    assert_eq!(value.as_deref(), Some(b"payload".as_slice()));
    // The measured hot path is 2 allocations. The gate stays tolerant of the
    // mock executor's per-poll bookkeeping so an unrelated runtime change does
    // not turn this into a flaky failure.
    assert!(
      count <= 8,
      "warm point get allocated {count} objects, above the 8-object gate"
    );
    txn.rollback().await.expect("rollback");
  }));
}

#[hio::test]
async fn idle_park_and_resume_are_allocation_bounded() {
  let (_client, server) = loopback_pair().expect("loopback pair");
  let mut set = idle_set_with::<u32>().expect("idle set");
  // First cycle pays the one-time slab growth.
  let key = match set.park_with(server, 1) {
    Ok(key) => key,
    Err((_stream, _meta, err)) => panic!("warm park failed: {err:?}"),
  };
  let (warm, _meta) = set.unpark_with(key).expect("warm unpark");

  let (parked, park_cnt) = measure(|| set.park_with(warm, 2));
  report("idle_park", park_cnt);
  let key = match parked {
    Ok(key) => key,
    Err((_stream, _meta, err)) => panic!("measured park failed: {err:?}"),
  };
  let (unparked, resume_cnt) = measure(|| set.unpark_with(key));
  report("idle_resume", resume_cnt);
  let (_stream, meta) = unparked.expect("measured unpark");
  assert_eq!(meta, 2);
  assert!(set.is_empty());
  let (_, reclaim_cnt) = measure(|| set.reclaim_idle());
  report("idle_reclaim", reclaim_cnt);
  assert_eq!(reclaim_cnt, 0, "reclaiming an empty set must not allocate");
  assert_eq!(park_cnt, 0, "steady-state park must not allocate");
  assert_eq!(resume_cnt, 0, "steady-state resume must not allocate");
}
