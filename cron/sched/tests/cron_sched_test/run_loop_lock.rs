//! Event-loop progress, backoff and cancellation under transaction lock contention.

use std::{cell::Cell, future::pending, time::Duration};

use anydb_cron_sched::{CronWake, ShardCronSched};
use anydb_spi_cron::CronErr;
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::NodeId;
use hio_exec::{join, sleep, timeout};
use hio_sync::Notify;

use super::{LockAt, locked_store};
use crate::common::{RecordingErrorSink, RecordingTarget, block_on, box_fut};

const DEADLINE: Duration = Duration::from_secs(2);

// A loop that never yields cannot be interrupted by an executor timeout.
fn bounded_clock() -> impl FnMut() -> u64 {
  let mut probe = 0;
  move || {
    probe += 1;
    assert!(probe <= 16, "scheduler spun without waiting");
    105_000
  }
}

#[test]
fn if259_locked_probe_dispatches_siblings_and_wakes_on_unlock() {
  block_on(box_fut(async {
    for table in [sys_table_id::CRON_JOB, sys_table_id::CRON_RUN] {
      let (store, lock, _) = locked_store(LockAt::Scan, table, &[32], true).await;
      let target = RecordingTarget::default();
      let sched = ShardCronSched::routed(
        NodeId::new(9),
        store,
        target.clone(),
        RecordingErrorSink::default(),
      )
      .with_max_concurrency(1);
      let wake = CronWake::new();
      let sleeping = Notify::new();
      let delay = Cell::new(Duration::ZERO);
      let run = sched.run_until(&wake, 3, bounded_clock(), |dur| {
        delay.set(dur);
        sleeping.notify_one();
        pending()
      });
      let control = async {
        sleeping.notified().await;
        assert!(lock.hits.get() > 0);
        assert!(!delay.get().is_zero() && delay.get() < DEADLINE);
        if table == sys_table_id::CRON_JOB {
          assert_eq!(&*target.fired.borrow(), &[(31, 100, true), (33, 100, true)]);
        } else {
          assert_eq!(
            &*target.fired.borrow(),
            &[(31, 100, true), (32, 100, true), (33, 100, true)]
          );
        }
        lock.active.set(false);
        wake.notify_schedule();
        sleeping.notified().await;
        assert_eq!(delay.get(), Duration::from_secs(15));
        wake.shutdown();
      };
      let (result, ()) = timeout(DEADLINE, join(run, control)).await.unwrap();
      let total = result.unwrap();
      assert_eq!((total.polled, total.succeeded, total.failed), (3, 3, 0));
      let mut fired = target.fired.borrow().clone();
      fired.sort_unstable();
      assert_eq!(fired, [(31, 100, true), (32, 100, true), (33, 100, true)]);
    }
  }));
}

#[test]
fn if259_slow_probe_claims_at_the_time_it_finishes() {
  block_on(box_fut(async {
    let (store, lock, _) = locked_store(LockAt::Scan, sys_table_id::CRON_JOB, &[32], false).await;
    let target = RecordingTarget::default();
    let sched = ShardCronSched::routed(
      NodeId::new(9),
      store,
      target.clone(),
      RecordingErrorSink::default(),
    );
    let wake = CronWake::new();
    // Time advances past the due date during the first probe, before any tick.
    let total = sched
      .run_until(
        &wake,
        3,
        || {
          if lock.hits.get() == 0 {
            90_000
          } else {
            105_000
          }
        },
        |_| async { wake.shutdown() },
      )
      .await
      .unwrap();
    assert_eq!(total.succeeded, 2);
    assert_eq!(&*target.fired.borrow(), &[(31, 100, true), (33, 100, true)]);
  }));
}

#[test]
fn if259_locked_tick_retries_on_timer_and_stops_during_backoff() {
  block_on(box_fut(async {
    let (store, lock, _) = locked_store(LockAt::Get, sys_table_id::CRON_RUN, &[31], false).await;
    let target = RecordingTarget::default();
    let sched = ShardCronSched::routed(
      NodeId::new(9),
      store,
      target.clone(),
      RecordingErrorSink::default(),
    );
    let wake = CronWake::new();
    let waiting = Notify::new();
    let waited = Cell::new(false);
    let run = sched.run_until(&wake, 1, bounded_clock(), |dur| {
      assert!(!dur.is_zero() && dur < DEADLINE);
      let first = !waited.replace(true);
      if first {
        assert_eq!(lock.hits.get(), 1);
        assert!(target.fired.borrow().is_empty());
      } else {
        waiting.notify_one();
      }
      async move {
        if first {
          sleep(dur).await;
        } else {
          pending().await
        }
      }
    });
    let stop = async {
      waiting.notified().await;
      assert_eq!(lock.hits.get(), 2);
      assert_eq!(&*target.fired.borrow(), &[(32, 100, true)]);
      wake.shutdown();
    };
    let (result, ()) = timeout(DEADLINE, join(run, stop)).await.unwrap();
    assert_eq!(result.unwrap().succeeded, 1);
  }));
}

#[test]
fn if259_locked_probe_does_not_hide_error_sink_failure() {
  block_on(box_fut(async {
    let (store, lock, _) = locked_store(LockAt::Scan, sys_table_id::CRON_JOB, &[32], false).await;
    let target = RecordingTarget {
      fail_job_id: Some(31),
      ..RecordingTarget::default()
    };
    let sink = RecordingErrorSink::default();
    sink.fail.set(true);
    let sched = ShardCronSched::routed(NodeId::new(9), store, target.clone(), sink);
    let wake = CronWake::new();
    let run = sched.run_until(&wake, 3, bounded_clock(), |_| pending());
    let result = timeout(DEADLINE, run).await.unwrap();
    assert!(matches!(result, Err(CronErr::Store(msg)) if msg.contains("error sink failed")));
    assert!(lock.hits.get() > 0);
    assert_eq!(
      &*target.fired.borrow(),
      &[(31, 100, false), (33, 100, true)]
    );
  }));
}
