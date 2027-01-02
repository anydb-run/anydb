//! r16h5: persistent `hio::fs::File` handles, zero-copy `write_owned`, and `IoSched` wiring.

use std::{
  alloc::{GlobalAlloc, Layout, System},
  cell::Cell,
  env, error, fs,
  future::Future,
  path::PathBuf,
  process,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  DataChunk, ExecContext, HioSpillDevice, RunFilterKind, SpillDevice, SpillManager, SpillRunReader,
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::Runtime;
use hio_fs::{IoClass, IoSched};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

const COPY_WATCH_BYTES: usize = 256 * 1024;

struct CopyWatchAlloc;

thread_local! {
  static WATCH_SIZE: Cell<usize> = const { Cell::new(0) };
  static WATCH_HITS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: forwards allocations to the system allocator after recording exact
// matches against the watched buffer size.
unsafe impl GlobalAlloc for CopyWatchAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    let target = WATCH_SIZE.try_with(Cell::get).unwrap_or(0);
    if target != 0 && layout.size() >= target {
      let _ = WATCH_HITS.try_with(|cell| cell.set(cell.get().saturating_add(1)));
    }
    // SAFETY: delegates verbatim to the system allocator.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: pointer and layout come from `System.alloc`.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOC: CopyWatchAlloc = CopyWatchAlloc;

fn temp_root(tag: &str) -> TestResult<PathBuf> {
  let nanos = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|elapsed| elapsed.as_nanos())
    .unwrap_or_default();
  let root = env::temp_dir().join(format!("anydb-r16h5-{tag}-{}-{nanos}", process::id()));
  fs::create_dir_all(&root)?;
  Ok(root)
}

fn build_chunk(row_cnt: usize) -> TestResult<DataChunk> {
  let row_li: Vec<_> = (0..row_cnt)
    .map(|id| {
      vec![
        OwnedDatum::Int8(id as i64),
        OwnedDatum::Text(format!("payload-{id:08}").into()),
      ]
    })
    .collect();
  Ok(DataChunk::from_row_iter(
    vec![SqlType::Int8, SqlType::Text],
    row_li,
  )?)
}

#[test]
fn spill_reuses_persistent_handle_across_many_block_reads() -> TestResult {
  let root = temp_root("reuse-fd")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let sched = Rc::new(IoSched::with_default());
    let device = HioSpillDevice::new(root.clone())
      .with_io_sched(Rc::clone(&sched))
      .with_io_class(IoClass::BACKGROUND);
    let fresh = device.fresh();
    let inner = &fresh;
    assert!(Rc::ptr_eq(inner.io_sched(), &sched));
    assert_eq!(inner.io_class(), IoClass::BACKGROUND);

    let mut manager = SpillManager::new(fresh, 1);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let run_cnt = 3_usize;
    let mut id_li = Vec::with_capacity(run_cnt);
    for _ in 0..run_cnt {
      let data = build_chunk(4_500)?;
      id_li.push(
        manager
          .write_run(0, &data, RunFilterKind::None, &mut ctx)
          .await?,
      );
    }
    let open_after_write = match manager.device().as_deref() {
      Some(dev) => dev.open_cnt(),
      None => return Err("device busy".into()),
    };
    assert_eq!(open_after_write, run_cnt as u64);

    // Reading every block of every run must not reopen any file.
    for id in id_li {
      let mut reader = SpillRunReader::open(&manager, id, &col_ty, None, &mut ctx)
        .await?
        .ok_or("missing run")?;
      let mut seen = 0_usize;
      while let Some(batch) = reader.next_chunk(&mut ctx).await? {
        seen += batch.row_len();
      }
      assert_eq!(seen, 4_500);
    }
    match manager.device().as_deref() {
      Some(dev) => {
        assert_eq!(
          dev.open_cnt(),
          run_cnt as u64,
          "block reads must reuse persistent file handles"
        );
        assert_eq!(dev.open_file_cnt(), run_cnt);
      }
      None => return Err("device busy".into()),
    }

    // Explicit async close releases every handle asynchronously.
    match manager.device_mut().as_deref_mut() {
      Some(dev) => {
        dev.close_all().await?;
        assert_eq!(dev.close_cnt(), run_cnt as u64);
        assert_eq!(dev.open_file_cnt(), 0);
      }
      None => return Err("device busy".into()),
    }
    manager.clear();
    fs::remove_dir_all(&root).ok();
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn write_owned_moves_buffer_without_full_copy_allocation() -> TestResult {
  let root = temp_root("zero-copy")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut device = HioSpillDevice::new(root.clone());
    let payload = vec![0x5a_u8; COPY_WATCH_BYTES];
    WATCH_HITS.with(|cell| cell.set(0));
    WATCH_SIZE.with(|cell| cell.set(COPY_WATCH_BYTES));
    device.write_owned(1, payload).await?;
    let hits = WATCH_HITS.with(Cell::get);
    WATCH_SIZE.with(|cell| cell.set(0));
    assert_eq!(
      hits, 0,
      "write_owned must move the owned buffer without allocating an AlignedBuf copy"
    );
    let back = device.read(1).await?;
    assert_eq!(back.len(), COPY_WATCH_BYTES);
    assert!(back.iter().all(|&b| b == 0x5a));
    device.close_all().await?;
    device.discard(1);
    fs::remove_dir_all(&root).ok();
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn hio_spill_device_rejects_missing_driver_without_std_fs_fallback() -> TestResult {
  let root = temp_root("no-driver")?;
  let mut device = HioSpillDevice::new(root.clone());
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);

  let mut write_fut = Box::pin(device.write_owned(1, b"hello".to_vec()));
  let write_poll = write_fut.as_mut().poll(&mut cx);
  assert!(
    matches!(write_poll, Poll::Ready(Err(_))),
    "write_owned must fail cleanly without a hio driver instead of falling back to std::fs"
  );
  drop(write_fut);

  let mut read_fut = Box::pin(device.read(1));
  let read_poll = read_fut.as_mut().poll(&mut cx);
  assert!(
    matches!(read_poll, Poll::Ready(Err(_))),
    "read must fail cleanly without a hio driver"
  );
  drop(read_fut);

  let mut range_fut = Box::pin(device.read_range(1, 0, 4));
  let range_poll = range_fut.as_mut().poll(&mut cx);
  assert!(
    matches!(range_poll, Poll::Ready(Err(_))),
    "read_range must fail cleanly without a hio driver"
  );
  drop(range_fut);

  fs::remove_dir_all(&root).ok();
  Ok(())
}

#[test]
fn spill_bounds_open_fd_cache_across_many_runs() -> TestResult {
  let root = temp_root("bounded-fd")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let device = HioSpillDevice::new(root.clone());
    assert_eq!(device.max_open_fd(), 32);
    let mut manager = SpillManager::new(device, 1);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let col_ty = vec![SqlType::Int8, SqlType::Text];
    let run_cnt = 80_usize;
    let mut id_li = Vec::with_capacity(run_cnt);
    for _ in 0..run_cnt {
      let data = build_chunk(32)?;
      id_li.push(
        manager
          .write_run(0, &data, RunFilterKind::None, &mut ctx)
          .await?,
      );
      if let Some(dev) = manager.device().as_deref() {
        assert!(dev.open_file_cnt() <= 32);
      }
    }
    for id in id_li {
      let mut reader = SpillRunReader::open(&manager, id, &col_ty, None, &mut ctx)
        .await?
        .ok_or("missing run")?;
      let mut seen = 0_usize;
      while let Some(batch) = reader.next_chunk(&mut ctx).await? {
        seen += batch.row_len();
      }
      assert_eq!(seen, 32);
      if let Some(dev) = manager.device().as_deref() {
        assert!(dev.open_file_cnt() <= 32);
      }
    }
    match manager.device().as_deref() {
      Some(dev) => {
        assert!(dev.open_file_cnt() <= 32);
        assert!(dev.close_cnt() >= 48);
      }
      None => return Err("device busy".into()),
    }
    manager.clear();
    fs::remove_dir_all(&root).ok();
    Ok::<_, Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn gv5_37_shared_core_io_sched_and_out_of_runtime_discard_remove_file() -> TestResult {
  let root = temp_root("gv5-37")?;
  let d1 = HioSpillDevice::new(root.clone());
  let d2 = HioSpillDevice::new(root.clone());
  assert!(
    Rc::ptr_eq(d1.io_sched(), d2.io_sched()),
    "HioSpillDevice instances on the same core must share one IoSched"
  );

  let rt = Runtime::new()?;
  let mut dev = HioSpillDevice::new(root.clone()).with_max_open_fd(1);
  rt.block_on(Box::pin(async {
    dev.write_owned(1, vec![0xab_u8; 4096]).await?;
    dev.write_owned(2, vec![0xcd_u8; 4096]).await?;
    assert_eq!(dev.open_file_cnt(), 1);
    let got = dev.read_range(1, 512, 1024).await?;
    assert_eq!(got.len(), 1024);
    assert!(got.iter().all(|&b| b == 0xab));
    assert!(dev.close_cnt() >= 2);
    dev.close_all().await?;
    Ok::<_, Box<dyn error::Error>>(())
  }))?;

  // Dropping outside a runtime must still remove spilled files on disk.
  assert_eq!(fs::read_dir(&root)?.count(), 2);
  drop(dev);
  assert_eq!(fs::read_dir(&root)?.count(), 0);
  fs::remove_dir_all(&root).ok();
  Ok(())
}
