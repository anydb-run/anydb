use core::{
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{thread::sleep, time::Instant};

use super::*;

#[derive(Default)]
struct SuspendableStore {
  rows: RefCell<Vec<UsageRow>>,
  suspend_next: Cell<bool>,
  write_then_suspend: Cell<bool>,
  fail_next: Cell<bool>,
  fail_left: Cell<u32>,
  slow_fail_ms: Cell<u64>,
  write_calls: Cell<u32>,
}

impl UsageStore for SuspendableStore {
  async fn writer_epoch(&self) -> Result<u64> {
    Ok(77)
  }

  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    self.write_calls.set(self.write_calls.get() + 1);
    if self.suspend_next.replace(false) {
      pending::<()>().await;
    }
    let slow_ms = self.slow_fail_ms.replace(0);
    if slow_ms > 0 {
      sleep(Duration::from_millis(slow_ms));
    }
    if self.fail_left.get() > 0 {
      self.fail_left.set(self.fail_left.get() - 1);
      return Err(anydb_usage::Error::InvalidUsage);
    }
    if self.fail_next.replace(false) {
      return Err(anydb_usage::Error::InvalidUsage);
    }
    {
      let mut rows = self.rows.borrow_mut();
      for row in row_li {
        assert_eq!(row.target, target);
        if let Some(slot) = rows.iter_mut().find(|existing| existing.key == row.key) {
          slot.value = row.value.clone();
        } else {
          rows.push(row.clone());
        }
      }
    }
    if self.write_then_suspend.replace(false) {
      pending::<()>().await;
    }
    Ok(())
  }

  async fn scan_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    Ok(Vec::new())
  }

  async fn delete_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    Ok(())
  }
}

#[test]
fn flush_cancellation_and_errors_preserve_dirty_buckets_and_acks() -> TestResult {
  let (sender, receiver) = channel_pair(8);
  let sink = sender.sink();
  let mut collector = receiver.into_collector(5).with_engine(EngineId::PG);
  let store = SuspendableStore::default();
  let (_source, abort) = test_abort();
  let hour = current_hour_ms() / anydb_usage::HOUR_MS;
  let org = OrgId::new(1);
  let db = DatabaseId::new(2);
  let user = UserId::new(4);

  // Enqueue both raw and metadata buckets plus a pending ack.
  let mut raw_batch = LocalUsageBatch::default();
  raw_batch.insert(
    (org, db, user, hour),
    RawUsageDelta::new(3, 4, 50).with_io_byte(100, 200),
  );
  sink
    .try_send_batch(raw_batch)
    .map_err(|_| "send raw failed")?;

  let mut meta_batch = LocalMetaUsageBatch::default();
  meta_batch.insert((org, db, hour), MetaUsageDelta::new(512, 0, 0, 2));
  sink
    .try_send_meta_batch(meta_batch)
    .map_err(|_| "send meta failed")?;

  let mut cx = Context::from_waker(Waker::noop());
  let mut ack_fut_1 = pin!(sink.flush());
  assert!(ack_fut_1.as_mut().poll(&mut cx).is_pending());

  // 1. Suspend during write_target and drop the flush Future (cancellation).
  store.suspend_next.set(true);
  {
    let mut flush_fut = pin!(collector.flush(&store, empty_budget(), &abort));
    assert!(flush_fut.as_mut().poll(&mut cx).is_pending());
  }
  assert!(store.rows.borrow().is_empty());
  assert_eq!(collector.boot_epoch(), Some(77));
  assert_eq!(collector.batch().dirty_cnt(), 1);
  assert_eq!(collector.meta_batch().dirty_cnt(), 1);
  assert!(
    ack_fut_1.as_mut().poll(&mut cx).is_pending(),
    "flush ack must not resolve prematurely after cancellation"
  );

  // Retry with no new events: both raw and metadata buckets persist once, ack resolves.
  let written = block_on(Box::pin(collector.flush(&store, empty_budget(), &abort)))?;
  assert_eq!(written, 3);
  assert_eq!(collector.batch().dirty_cnt(), 0);
  assert_eq!(collector.meta_batch().dirty_cnt(), 0);
  assert_eq!(collector.boot_epoch(), Some(77));
  assert!(matches!(
    ack_fut_1.as_mut().poll(&mut cx),
    Poll::Ready(Ok(()))
  ));

  // Verify exact cumulative totals and boot epoch in stored rows.
  {
    let rows = store.rows.borrow();
    assert_eq!(rows.len(), 3);
    let user_row = rows
      .iter()
      .find(|r| {
        parse_colocated_usage_key(r.key.as_slice())
          .and_then(|(_, tid, tag)| {
            (tid == UsageDeltaRow::TABLE && tag == b'r')
              .then(|| UsageDeltaRowKey::decode(&r.key.as_slice()[19..]).ok())
          })
          .flatten()
          .is_some_and(|pk| pk.subject_kind == SUBJECT_USER && pk.subject_id == user.get())
      })
      .ok_or("missing user usage row")?;
    let decoded_raw = decode_usage_delta_row(user_row.key.as_slice(), user_row.value.as_slice())?;
    assert_eq!(
      raw_delta_from_row(&decoded_raw),
      RawUsageDelta::new(3, 4, 50).with_io_byte(100, 200)
    );
    let meta_row = rows
      .iter()
      .find(|r| {
        parse_colocated_usage_key(r.key.as_slice())
          .is_some_and(|(_, tid, tag)| tid == UsageMetaDeltaRow::TABLE && tag == b'r')
      })
      .ok_or("missing meta usage row")?;
    let meta_pk = UsageMetaDeltaRowKey::decode(&meta_row.key.as_slice()[19..])?;
    assert_eq!(meta_pk.boot_epoch, 77);
    let decoded_meta =
      decode_usage_meta_delta_row(meta_row.key.as_slice(), meta_row.value.as_slice())?;
    assert_eq!(
      meta_delta_from_row(&decoded_meta),
      MetaUsageDelta::new(512, 0, 0, 2)
    );
  }
  store.rows.borrow_mut().clear();

  // 2. Write returns error: dirty buckets and ack stay intact until retry succeeds.
  let mut raw_err = LocalUsageBatch::default();
  raw_err.insert((org, db, user, hour), RawUsageDelta::new(1, 0, 10));
  sink.try_send_batch(raw_err).map_err(|_| "send failed")?;
  let mut meta_err = LocalMetaUsageBatch::default();
  meta_err.insert((org, db, hour), MetaUsageDelta::new(64, 0, 0, 1));
  sink
    .try_send_meta_batch(meta_err)
    .map_err(|_| "send failed")?;

  let mut ack_fut_2 = pin!(sink.flush());
  assert!(ack_fut_2.as_mut().poll(&mut cx).is_pending());
  store.fail_next.set(true);
  assert!(matches!(
    block_on(Box::pin(collector.flush(&store, empty_budget(), &abort))),
    Err(UsageError::InvalidUsage)
  ));
  assert!(ack_fut_2.as_mut().poll(&mut cx).is_pending());
  assert_eq!(collector.batch().dirty_cnt(), 1);
  assert_eq!(collector.meta_batch().dirty_cnt(), 1);
  assert_eq!(
    block_on(Box::pin(collector.flush(&store, empty_budget(), &abort)))?,
    3
  );
  assert!(matches!(
    ack_fut_2.as_mut().poll(&mut cx),
    Poll::Ready(Ok(()))
  ));

  // 3. Written-but-unacknowledged: write succeeds in store then suspends before ack;
  //    dropping flush future keeps ack pending and retry finishes idempotently.
  let mut raw_partial = LocalUsageBatch::default();
  raw_partial.insert((org, db, user, hour), RawUsageDelta::new(2, 0, 5));
  sink
    .try_send_batch(raw_partial)
    .map_err(|_| "send failed")?;
  let mut ack_fut_3 = pin!(sink.flush());
  assert!(ack_fut_3.as_mut().poll(&mut cx).is_pending());
  store.write_then_suspend.set(true);
  {
    let mut flush_fut = pin!(collector.flush(&store, empty_budget(), &abort));
    assert!(flush_fut.as_mut().poll(&mut cx).is_pending());
  }
  assert!(ack_fut_3.as_mut().poll(&mut cx).is_pending());
  assert_eq!(collector.batch().dirty_cnt(), 1);
  assert_eq!(
    block_on(Box::pin(collector.flush(&store, empty_budget(), &abort)))?,
    2
  );
  assert!(matches!(
    ack_fut_3.as_mut().poll(&mut cx),
    Poll::Ready(Ok(()))
  ));
  let final_user_row = store
    .rows
    .borrow()
    .iter()
    .find(|r| {
      parse_colocated_usage_key(r.key.as_slice())
        .and_then(|(_, tid, tag)| {
          (tid == UsageDeltaRow::TABLE && tag == b'r')
            .then(|| UsageDeltaRowKey::decode(&r.key.as_slice()[19..]).ok())
        })
        .flatten()
        .is_some_and(|pk| pk.subject_kind == SUBJECT_USER && pk.subject_id == user.get())
    })
    .cloned()
    .ok_or("missing final user row")?;
  let final_decoded = decode_usage_delta_row(
    final_user_row.key.as_slice(),
    final_user_row.value.as_slice(),
  )?;
  assert_eq!(
    raw_delta_from_row(&final_decoded),
    RawUsageDelta::new(6, 4, 65).with_io_byte(100, 200)
  );

  // 4. Receiver closed: pending and subsequent flush calls fail promptly without hanging.
  let mut ack_fut_4 = pin!(sink.flush());
  assert!(ack_fut_4.as_mut().poll(&mut cx).is_pending());
  collector.drain();
  drop(collector);
  assert!(matches!(
    ack_fut_4.as_mut().poll(&mut cx),
    Poll::Ready(Err(_))
  ));
  assert!(matches!(
    block_on(Box::pin(sink.flush())),
    Err(UsageError::ChannelClosed)
  ));

  Ok(())
}

#[test]
fn retry_deadlines_follow_failure_time_and_idle_periods_stay_write_free() -> TestResult {
  block_on(Box::pin(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(5).with_engine(EngineId::PG);
    let store = SuspendableStore::default();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;
    let key = (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour);
    let delta = RawUsageDelta::new(3, 4, 50);
    let mut batch = LocalUsageBatch::default();
    batch.insert(key, delta);
    sink.try_send_batch(batch).map_err(|_| "send failed")?;
    assert_eq!(store.write_calls.get(), 0);
    collector.drain();
    assert_eq!(store.write_calls.get(), 0);

    let interval = Duration::from_secs(120);
    let start = Instant::now();
    assert_eq!(collector.flush_in(start, interval), Some(interval));
    let t0 = start + interval;
    store.fail_left.set(2);

    // First write fails at t0; the retry deadline is five seconds later.
    assert!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(t0, interval),
          false,
          empty_budget(),
          &abort
        )
        .await
        .is_err()
    );
    assert_eq!(collector.fail_cnt(), 1);
    assert_eq!(collector.last_ok_at(), None);
    assert_eq!(store.write_calls.get(), 1);
    assert_eq!(
      collector.flush_in(t0, interval),
      Some(Duration::from_secs(5))
    );

    // No premature retry before the deadline.
    assert_eq!(
      collector.flush_in(t0 + Duration::from_secs(4), interval),
      Some(Duration::from_secs(1))
    );
    assert_eq!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(t0 + Duration::from_secs(4), interval),
          false,
          empty_budget(),
          &abort,
        )
        .await?,
      0
    );
    assert_eq!(store.write_calls.get(), 1);

    // Second failure at t0 + 5 s schedules the next retry at t0 + 10 s.
    assert!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(t0 + Duration::from_secs(5), interval),
          false,
          empty_budget(),
          &abort,
        )
        .await
        .is_err()
    );
    assert_eq!(collector.fail_cnt(), 2);
    assert_eq!(store.write_calls.get(), 2);
    assert_eq!(
      collector.flush_in(t0 + Duration::from_secs(5), interval),
      Some(Duration::from_secs(5))
    );
    assert_eq!(
      collector.flush_in(t0 + Duration::from_secs(9), interval),
      Some(Duration::from_secs(1))
    );
    assert_eq!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(t0 + Duration::from_secs(9), interval),
          false,
          empty_budget(),
          &abort,
        )
        .await?,
      0
    );
    assert_eq!(store.write_calls.get(), 2);

    // Recovery at t0 + 10 s writes the hour bucket exactly once.
    let ok_at = t0 + Duration::from_secs(10);
    assert_eq!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(ok_at, interval),
          false,
          empty_budget(),
          &abort
        )
        .await?,
      2
    );
    assert_eq!(collector.fail_cnt(), 0);
    assert_eq!(collector.last_ok_at(), Some(ok_at));
    assert_eq!(store.write_calls.get(), 3);
    {
      let rows = store.rows.borrow();
      assert_eq!(rows.len(), 2);
      for row in rows.iter() {
        let decoded = decode_usage_delta_row(row.key.as_slice(), row.value.as_slice())?;
        assert_eq!(raw_delta_from_row(&decoded), delta);
      }
    }

    // Ten idle periods perform no storage writes.
    let writes_after_recovery = store.write_calls.get();
    for cycle in 1..=10_u32 {
      let now = ok_at + interval * cycle;
      assert_eq!(
        collector
          .flush_ready_at(
            &store,
            FlushAt::new(now, interval),
            false,
            empty_budget(),
            &abort
          )
          .await?,
        0
      );
    }
    assert_eq!(store.write_calls.get(), writes_after_recovery);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn slow_failure_reschedules_retry_from_completion_time() -> TestResult {
  block_on(Box::pin(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(5).with_engine(EngineId::PG);
    let store = SuspendableStore::default();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;
    let key = (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour);
    let mut batch = LocalUsageBatch::default();
    batch.insert(key, RawUsageDelta::new(1, 0, 10));
    sink.try_send_batch(batch).map_err(|_| "send failed")?;
    collector.drain();

    let interval = Duration::from_secs(120);
    store.fail_left.set(1);
    store.slow_fail_ms.set(5_100);
    let before = Instant::now();
    assert!(
      collector
        .flush_ready(&store, interval, true, empty_budget(), &abort)
        .await
        .is_err()
    );
    let after = Instant::now();
    assert!(after.saturating_duration_since(before) >= Duration::from_secs(5));
    assert_eq!(collector.fail_cnt(), 1);
    assert_eq!(collector.last_ok_at(), None);
    assert_eq!(collector.batch().dirty_cnt(), 1);
    let remaining = collector
      .flush_in(after, interval)
      .ok_or("missing retry deadline")?;
    assert!(
      remaining > Duration::from_secs(4),
      "stale retry deadline after slow failure: {remaining:?}"
    );
    assert!(remaining <= Duration::from_secs(5));
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn shutdown_flush_failure_stays_visible_with_dirty_retry_deadline() -> TestResult {
  block_on(Box::pin(async {
    let (sender, receiver) = channel_pair(8);
    let sink = sender.sink();
    let mut collector = receiver.into_collector(5).with_engine(EngineId::PG);
    let store = SuspendableStore::default();
    let (_source, abort) = test_abort();
    let hour = current_hour_ms() / anydb_usage::HOUR_MS;
    let key = (OrgId::new(1), DatabaseId::new(2), UserId::new(4), hour);
    let mut batch = LocalUsageBatch::default();
    batch.insert(key, RawUsageDelta::new(1, 0, 10));
    sink.try_send_batch(batch).map_err(|_| "send failed")?;
    collector.drain();
    assert_eq!(store.write_calls.get(), 0);

    let interval = Duration::from_secs(120);
    let now = Instant::now();
    store.fail_left.set(1);
    assert!(
      collector
        .flush_ready_at(
          &store,
          FlushAt::new(now, interval),
          true,
          empty_budget(),
          &abort
        )
        .await
        .is_err()
    );
    assert_eq!(collector.fail_cnt(), 1);
    assert_eq!(collector.last_ok_at(), None);
    assert_eq!(collector.batch().dirty_cnt(), 1);
    assert_eq!(store.write_calls.get(), 1);
    assert_eq!(
      collector.flush_in(now, interval),
      Some(Duration::from_secs(5))
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
