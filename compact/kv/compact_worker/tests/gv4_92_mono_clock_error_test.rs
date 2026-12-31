//! GV4_92: missing executor monotonic clock context returns an error instead of zero.

use core::{
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::error::Error;

use anydb_kv_compact_worker::{LoopCfg, run_worker_loop};
use anydb_mock_obj::MemObjStore;
use anydb_spi_compact::CompactErr;

type TestResult = Result<(), Box<dyn Error>>;

fn worker_cfg() -> LoopCfg {
  LoopCfg {
    worker_id: Box::from("gv4-92-w"),
    poll_ms: 10,
    heartbeat_ms: 1_000,
    lease_timeout_ms: 5_000,
    shutdown_grace_ms: 0,
    max_job_cnt: 1,
    bottommost_level: 6,
    staging_dir: None,
  }
}

#[test]
fn gv4_92_missing_executor_monotonic_clock_returns_error() -> TestResult {
  // Poll outside any hio executor context so try_now_ms reports ExecError::NoExecutor.
  let cfg = worker_cfg();
  let fut = run_worker_loop(MemObjStore::new(), &cfg, pending::<()>());
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  let res = match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(res) => res,
    Poll::Pending => return Err("expected an immediate monotonic clock error".into()),
  };
  let err = match res {
    Ok(()) => return Err("expected a monotonic clock error, got a clean shutdown".into()),
    Err(err) => err,
  };
  match err {
    CompactErr::Internal(msg) => {
      assert!(
        msg.contains("monotonic"),
        "expected monotonic clock context in error message, got {msg}"
      );
    }
    other => return Err(format!("unexpected compaction error variant: {other:?}").into()),
  }
  Ok(())
}
