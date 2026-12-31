//! Regression tests for GV2_25: lock-free single-core `ParallelClient`
//! request/cancel transport and observable `HioSpillDevice` discard errors.

use core::{cell::Cell, time::Duration};
use std::{
  env, error, fs,
  path::PathBuf,
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_exec::{
  AggSpec, AggregateExec, ChunkRowsExec, DataRow, Error, ExecContext, HioSpillDevice, PhysExec,
  RowChunkSource, ScalarExpr, ScanExec, SpillDevice, ValuesExec,
  parallel::{ParallelEndpoint, spawn_worker},
};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::AggFunc;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, Runtime, spawn_local, time::timeout, yield_now};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;
type TestCtx = ExecContext<PgDialect, NoSysView, ScopedMemKvStore>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> TestResult<Self> {
    let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|d| d.as_nanos())
      .unwrap_or_default();
    let path = env::temp_dir().join(format!("anydb-gv2-25-{tag}-{}-{nanos}", process::id()));
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

struct SingleChunkSource {
  row_li: Vec<DataRow>,
  sent: bool,
  started_cnt: Rc<Cell<usize>>,
}

impl RowChunkSource for SingleChunkSource {
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>, Error> {
    if self.sent {
      self.started_cnt.set(self.started_cnt.get() + 1);
      return Ok(None);
    }
    self.sent = true;
    Ok(Some(self.row_li.clone()))
  }

  fn reset(&mut self) {
    self.sent = false;
  }
}

fn build_agg_exec_chunked(started_cnt: Rc<Cell<usize>>) -> PhysExec<ScopedMemKvStore> {
  let rows: Vec<DataRow> = (0..512)
    .map(|i| vec![OwnedDatum::Int8(i % 16), OwnedDatum::Int8(i % 13)])
    .collect();
  let source = SingleChunkSource {
    row_li: rows,
    sent: false,
    started_cnt,
  };
  let input = Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
    ChunkRowsExec::new(vec![SqlType::Int8, SqlType::Int8], Box::new(source)),
  ))));
  PhysExec::Aggregate(Box::new(AggregateExec::new(
    input,
    vec![0],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ],
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
  )))
}

fn build_small_agg_exec() -> PhysExec<ScopedMemKvStore> {
  let rows: Vec<DataRow> = (0..512)
    .map(|i| vec![OwnedDatum::Int8(i % 16), OwnedDatum::Int8(i % 13)])
    .collect();
  let input = Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8, SqlType::Int8],
    rows,
  )));
  PhysExec::Aggregate(Box::new(AggregateExec::new(
    input,
    vec![0],
    Vec::new(),
    vec![
      AggSpec::count_star(),
      AggSpec::new(AggFunc::Sum, Some(ScalarExpr::Col(1))),
    ],
    vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
  )))
}

#[test]
fn lock_free_parallel_client_concurrent_send_and_cancel_no_false_overflow() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    // Queue cap = 2 forces concurrent same-core tasks sharing `client0` to contend
    // on `RequestPeer` without `Mutex` or `RefCell::borrow_mut` panics.
    let mut endpoints = ParallelEndpoint::build(2, 2);
    let e1 = endpoints.pop().ok_or("missing endpoint 1")?;
    let e0 = endpoints.pop().ok_or("missing endpoint 0")?;
    let (client0, worker0) = e0.split();
    let (client1, worker1) = e1.split();
    spawn_worker(worker0);
    spawn_worker(worker1);
    let client0 = Rc::new(client0);

    let mut handles = Vec::with_capacity(16);
    for _ in 0..16 {
      let c = Rc::clone(&client0);
      handles.push(spawn_local(async move {
        let mut exec = build_small_agg_exec();
        let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(c);
        let mut row_cnt = 0_usize;
        while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
          row_cnt += chunk.row_len();
        }
        Ok::<usize, Error>(row_cnt)
      }));
    }
    for h in handles {
      let cnt = timeout(Duration::from_secs(3), h)
        .await
        .map_err(|_| "concurrent parallel agg timed out")??;
      assert_eq!(cnt?, 16);
    }
    assert_eq!(client0.cancel_overflow_cnt(), 0);
    assert_eq!(client0.cancel_drop_cnt(), 0);

    // Cancelling <= 64 tasks sequentially while the ring has space must not trigger
    // any false `cancel_overflow_cnt`.
    let mut endpoints_c = ParallelEndpoint::build(2, 512);
    let ec1 = endpoints_c.pop().ok_or("missing cancel endpoint 1")?;
    let ec0 = endpoints_c.pop().ok_or("missing cancel endpoint 0")?;
    let (client_c, worker_c0) = ec0.split();
    let (client_c1, worker_c1) = ec1.split();
    spawn_worker(worker_c0);
    let client_c = Rc::new(client_c);

    let started = Rc::new(Cell::new(0_usize));
    let mut cancel_handles = Vec::with_capacity(32);
    for _ in 0..32 {
      let c = Rc::clone(&client_c);
      let started = Rc::clone(&started);
      cancel_handles.push(spawn_local(async move {
        let mut exec = build_agg_exec_chunked(started);
        let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_parallel(c);
        let _ = exec.next_chunk(&mut ctx).await;
      }));
    }
    for _ in 0..4096 {
      if started.get() == 32 {
        break;
      }
      yield_now().await;
    }
    assert_eq!(started.get(), 32);
    for h in &cancel_handles {
      h.cancel();
    }
    for h in cancel_handles {
      let _ = h.await;
    }
    assert_eq!(
      client_c.cancel_overflow_cnt(),
      0,
      "unfilled cancel ring must never report false overflow"
    );
    assert_eq!(client_c.cancel_drop_cnt(), 0);

    drop(worker_c1);
    drop(client_c1);
    drop(client1);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spill_device_discard_records_unlink_error_instead_of_swallowing() -> TestResult {
  let root = TempDir::new("discard-err")?;
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let mut device = HioSpillDevice::new(root.0.clone());
    device.write_owned(1, b"spill-payload-1".to_vec()).await?;
    device.write_owned(2, b"spill-payload-2".to_vec()).await?;
    device.close_run(1).await?;

    // Normal discard deletes run 2 cleanly without incrementing `discard_err_cnt`.
    device.discard(2);
    device.drain_discards().await;
    assert_eq!(device.discard_err_cnt(), 0);

    // Replace run 1's backing file with a directory so async `remove_file` fails
    // with EISDIR (`!= ErrorKind::NotFound`) and increments `discard_err_cnt`.
    let mut run_li = fs::read_dir(&root.0)?
      .filter_map(Result::ok)
      .map(|entry| entry.path())
      .collect::<Vec<_>>();
    assert_eq!(run_li.len(), 1);
    let run_path = run_li.pop().ok_or("missing spill run file")?;
    fs::remove_file(&run_path)?;
    fs::create_dir(&run_path)?;

    device.discard(1);
    device.drain_discards().await;
    assert_eq!(
      device.discard_err_cnt(),
      1,
      "failed unlink during discard must be observable via discard_err_cnt"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn spill_device_discard_outside_runtime_records_spawn_error() -> TestResult {
  let root = TempDir::new("discard-no-rt")?;
  let rt = Runtime::new()?;
  let mut device = rt.block_on(Box::pin(async {
    let mut dev = HioSpillDevice::new(root.0.clone());
    dev.write_owned(1, b"spill-payload".to_vec()).await?;
    dev.close_all().await?;
    Ok::<_, Box<dyn error::Error>>(dev)
  }))?;

  // Outside the `Runtime`, `try_spawn_local` fails and must be counted as observable error.
  device.discard(1);
  assert_eq!(device.discard_err_cnt(), 1);
  Ok(())
}
