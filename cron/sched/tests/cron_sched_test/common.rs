use std::{
  cell::{Cell, RefCell},
  future::{Future, pending, poll_fn},
  pin::pin,
  rc::Rc,
  task::{Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use anydb_cron_sched::{CronWake, KvCronStore, ShardCronSched};
use anydb_mock_kv::spi::MemKvStore;
use anydb_spi_cron::{
  CronAction, CronClaim, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunStatus, CronStore,
  CronTarget, parse_action,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, Epoch, JobId, NodeId, TenantId};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerErr, WorkerResult};
use anydb_store::rel_table_range;
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};
use hlc_clock::HlcTs;

#[derive(Clone, Default)]
pub(super) struct RecordingErrorSink {
  pub(super) err_li: Rc<RefCell<Vec<ErrorRecord>>>,
  pub(super) fail: Rc<Cell<bool>>,
}

impl ErrorSink for RecordingErrorSink {
  async fn record_error(&self, rec: ErrorRecord) -> WorkerResult<()> {
    if self.fail.get() {
      return Err(WorkerErr::Db(Box::from("simulated error sink failure")));
    }
    self.err_li.borrow_mut().push(rec);
    Ok(())
  }
}

#[derive(Clone)]
struct SleepWake;

impl RemoteWake for SleepWake {
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }

  fn wake_from_core(&self, _core: CoreId) -> IoResult<()> {
    Ok(())
  }
}

struct SleepDriver;

impl IoDriver for SleepDriver {
  type Wake = SleepWake;

  fn local_wake(&self) -> Self::Wake {
    SleepWake
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(0)
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    if let Some(dur) = timeout {
      thread::sleep(dur);
    }
    Ok(0)
  }

  fn reclaim_idle(&self) {}
}

pub(super) fn block_on<F: Future>(fut: F) -> F::Output {
  let exec = Executor::new(Rc::new(SleepDriver));
  exec.block_on(fut)
}

pub(super) type FiredLog = Rc<RefCell<Vec<(u64, i64, bool)>>>;

#[derive(Clone, Default)]
pub(super) struct RecordingTarget {
  pub(super) fired: FiredLog,
  pub(super) fail_job_id: Option<u64>,
}

impl CronTarget for RecordingTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let should_fail = self.fail_job_id == Some(job.job_id.get());
    self
      .fired
      .borrow_mut()
      .push((job.job_id.get(), fire_sec, !should_fail));
    if should_fail {
      return Err(CronErr::Target(Box::from("simulated target failure")));
    }
    Ok(())
  }
}
