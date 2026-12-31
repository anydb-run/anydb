use std::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  rc::Rc,
  thread,
  time::Duration,
};

use anydb_spi_cron::{CronErr, CronJobMeta, CronResult, CronTarget};
use anydb_spi_worker::{ErrorRecord, ErrorSink, WorkerErr, WorkerResult};
use hio_exec::Executor;
use hio_trait::{CoreId, IoDriver, IoResult, RemoteWake};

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

// Type-erase test futures so `block_on` coroutines stay shallow under default recursion limits.
pub(super) fn box_fut<'a, F: Future + 'a>(fut: F) -> Pin<Box<dyn Future<Output = F::Output> + 'a>> {
  Box::pin(fut)
}

pub(super) fn block_on<T>(fut: Pin<Box<dyn Future<Output = T> + '_>>) -> T {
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
