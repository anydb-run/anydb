use core::{
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
};

use super::*;

#[derive(Default)]
struct SuspendableStore {
  rows: RefCell<Vec<UsageRow>>,
  suspend_next: Cell<bool>,
  write_then_suspend: Cell<bool>,
  fail_next: Cell<bool>,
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
    if self.suspend_next.replace(false) {
      pending::<()>().await;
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
  let written = block_on(collector.flush(&store, empty_budget(), &abort))?;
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
    let decoded_raw = decode_usage_delta_row(user_row.value.as_slice())?;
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
    let decoded_meta = decode_usage_meta_delta_row(meta_row.value.as_slice())?;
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
    block_on(collector.flush(&store, empty_budget(), &abort)),
    Err(UsageError::InvalidUsage)
  ));
  assert!(ack_fut_2.as_mut().poll(&mut cx).is_pending());
  assert_eq!(collector.batch().dirty_cnt(), 1);
  assert_eq!(collector.meta_batch().dirty_cnt(), 1);
  assert_eq!(
    block_on(collector.flush(&store, empty_budget(), &abort))?,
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
    block_on(collector.flush(&store, empty_budget(), &abort))?,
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
  let final_decoded = decode_usage_delta_row(final_user_row.value.as_slice())?;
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
    block_on(sink.flush()),
    Err(UsageError::ChannelClosed)
  ));

  Ok(())
}
