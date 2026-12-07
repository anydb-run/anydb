//! `NOTIFY` transaction overlay, durable log, GC, CDC fan-out and protocol
//! boundaries.

use std::{collections::BTreeMap, error::Error as StdError, ops::Bound, rc::Rc};

use anydb_base::{DatabaseId, EngineKind, KeyspaceSlot, TenantId, Tso};
use anydb_cdc::{CdcChange, CdcChangeBatch};
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_pg_server::{
  Error,
  notify::{
    KvPair, NOTIFY_CHANNEL_MAX, NOTIFY_PAYLOAD_MAX, Notification, NotificationFrame, NotifyBuffer,
    NotifyLogStore, NotifyLogWrite, ReadyTag, SessionNotifyQueue, commit_buffer,
    decode_notification, encode_notification, gc_before_bucket,
    hub::{NotifyHub, SessionId},
    notify_log_key, notify_scan_bound, parse_notify_log_key,
  },
};
use hio::{MockRuntime, RemoteWake};
use hio_mesh::WakeMatrix;

const TENANT: TenantId = TenantId(1);
const DB: DatabaseId = DatabaseId(2);

/// TSO value of one physical millisecond count.
fn tso(physical_ms: u64) -> u64 {
  physical_ms << 18
}

/// Wake handle that accepts every notification without allocating.
#[derive(Clone)]
struct NoopWake;

impl RemoteWake for NoopWake {
  fn wake(&self) -> hio::IoResult<()> {
    Ok(())
  }
}

/// Ordered in-memory durable notification log used by these tests.
#[derive(Default)]
struct MemLog {
  map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl MemLog {
  fn new() -> Self {
    Self::default()
  }

  fn len(&self) -> usize {
    self.map.len()
  }

  fn is_empty(&self) -> bool {
    self.map.is_empty()
  }
}

impl NotifyLogWrite for MemLog {
  fn put(&mut self, key: &[u8], value: &[u8]) -> anydb_pg_server::Result<()> {
    self.map.insert(key.to_vec(), value.to_vec());
    Ok(())
  }
}

impl NotifyLogStore for MemLog {
  async fn scan(
    &mut self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> anydb_pg_server::Result<Vec<KvPair>> {
    if !end.is_empty() && begin >= end {
      return Ok(Vec::new());
    }
    let take = limit as usize;
    let row_li = if end.is_empty() {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Unbounded))
        .take(take)
    } else {
      self
        .map
        .range::<[u8], _>((Bound::Included(begin), Bound::Excluded(end)))
        .take(take)
    };
    Ok(
      row_li
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect(),
    )
  }

  async fn delete(&mut self, key: &[u8]) -> anydb_pg_server::Result<()> {
    self.map.remove(key);
    Ok(())
  }
}

/// One committed notification row.
fn row(
  start_ts: u64,
  seq: u64,
  sender_pid: u32,
  channel: &str,
  payload: &str,
) -> (Vec<u8>, Vec<u8>) {
  let notification = Notification::new(channel, payload).expect("notification");
  (
    notify_log_key(TENANT, DB, start_ts, seq),
    encode_notification(sender_pid, &notification),
  )
}

/// One CDC `Put` change of a notification row.
fn change(start_ts: u64, commit_ts: u64, value_li: (Vec<u8>, Vec<u8>)) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key: value_li.0,
    value: Some(value_li.1),
    old_value: None,
    start_ts: Tso::new(start_ts),
    commit_ts: Tso::new(commit_ts),
    origin: CdcOrigin::Local,
  }
}

/// One ordered CDC batch.
fn batch(change_li: Vec<CdcChange>) -> CdcChangeBatch {
  CdcChangeBatch {
    slot: KeyspaceSlot::Engine(EngineKind::Pg),
    resolved_ts: Tso::new(u64::MAX),
    change_li,
  }
}

fn hub() -> NotifyHub<NoopWake> {
  let matrix = WakeMatrix::new(vec![NoopWake, NoopWake]).expect("matrix");
  NotifyHub::new(Rc::new(matrix))
}

#[test]
fn buffer_dedups_and_enforces_limits() {
  let mut buffer = NotifyBuffer::new();
  assert!(buffer.notify("chan", "payload").expect("stage"));
  assert!(!buffer.notify("chan", "payload").expect("dedup"));
  assert!(buffer.notify("chan", "other").expect("stage"));
  assert_eq!(buffer.pending_cnt(), 2);

  let max = "x".repeat(NOTIFY_PAYLOAD_MAX);
  assert!(buffer.notify("chan", &max).is_ok());
  let over = "x".repeat(NOTIFY_PAYLOAD_MAX + 1);
  assert!(matches!(
    buffer.notify("chan", &over),
    Err(Error::PayloadTooLong { .. })
  ));

  let long_channel = "c".repeat(NOTIFY_CHANNEL_MAX + 1);
  assert!(matches!(
    buffer.notify(&long_channel, "p"),
    Err(Error::InvalidChannel { .. })
  ));
  assert!(matches!(
    buffer.notify("", "p"),
    Err(Error::InvalidChannel { .. })
  ));
  assert!(matches!(
    buffer.notify("chan", "a\0b"),
    Err(Error::EmbeddedNul { .. })
  ));

  let committed = buffer.commit();
  assert_eq!(committed.len(), 3);
  assert!(buffer.is_empty());
}

#[test]
fn savepoint_rollback_and_release_retag_entries() {
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "outer").expect("outer");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "inner").expect("inner");
  assert_eq!(buffer.rollback_to_savepoint("sp").expect("rollback"), 1);
  let committed = buffer.commit();
  assert_eq!(committed.len(), 1);
  assert_eq!(committed[0].payload(), "outer");

  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "a").expect("a");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "b").expect("b");
  buffer.release_savepoint("sp").expect("release");
  assert_eq!(buffer.commit().len(), 2);

  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "a").expect("a");
  buffer.savepoint("s1").expect("s1");
  buffer.notify("chan", "b").expect("b");
  buffer.savepoint("s2").expect("s2");
  buffer.notify("chan", "c").expect("c");
  assert_eq!(buffer.rollback_to_savepoint("s1").expect("rollback"), 2);
  // The deduplication set follows the discarded entries, so the same payload
  // can be staged again after the rollback.
  assert!(buffer.notify("chan", "b").expect("restage"));
  let committed = buffer.commit();
  assert_eq!(committed.len(), 2);
  assert_eq!(committed[0].payload(), "a");
  assert_eq!(committed[1].payload(), "b");
}

#[test]
fn rollback_writes_nothing_and_commit_writes_atomically() {
  let mut log = MemLog::new();
  let start_ts = tso(1_000);
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "lost").expect("stage");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "also lost").expect("stage");
  assert_eq!(buffer.rollback_to_savepoint("sp").expect("rollback"), 1);
  buffer.rollback();
  let committed = commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts, 42).expect("commit");
  assert_eq!(committed.cnt, 0);
  assert!(log.is_empty());

  buffer.notify("chan", "kept").expect("stage");
  let committed = commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts, 42).expect("commit");
  assert_eq!(committed.cnt, 1);
  assert_eq!(log.len(), 1);

  let key = &committed.key_li[0];
  let parsed = parse_notify_log_key(key).expect("parse key");
  assert_eq!(
    (
      parsed.tenant,
      parsed.db,
      parsed.bucket,
      parsed.start_ts,
      parsed.seq
    ),
    (TENANT, DB, 0, start_ts, 0)
  );
  assert_eq!(key, &notify_log_key(TENANT, DB, start_ts, 0));
  let (sender_pid, notification) = decode_notification(&log.map[key]).expect("decode");
  assert_eq!(
    sender_pid, 42,
    "the sender's PID is persisted, not the listener's"
  );
  assert_eq!(notification.payload(), "kept");
}

#[test]
fn commit_buffer_keeps_notifications_when_the_writer_fails() {
  struct FailingLog;
  impl NotifyLogWrite for FailingLog {
    fn put(&mut self, _key: &[u8], _value: &[u8]) -> anydb_pg_server::Result<()> {
      Err(Error::Wake)
    }
  }
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "must survive").expect("stage");
  let mut log = FailingLog;
  assert!(commit_buffer(&mut buffer, &mut log, TENANT, DB, tso(1_000), 1).is_err());
  assert_eq!(
    buffer.pending_cnt(),
    1,
    "a failed write must not drop staged notifications"
  );
}

#[test]
fn durable_log_is_isolated_by_tenant_and_database() -> Result<(), Box<dyn StdError>> {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut log = MemLog::new();
    let other_db = DatabaseId(3);
    let start_ts = tso(4_000);
    let mut buffer = NotifyBuffer::new();
    buffer.notify("chan", "db2").expect("db2");
    commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts, 1).expect("commit db2");
    buffer.notify("chan", "db3").expect("db3");
    commit_buffer(&mut buffer, &mut log, TENANT, other_db, start_ts, 2).expect("commit db3");

    let (begin, end) = notify_scan_bound(TENANT, DB, 0);
    let row_li = log.scan(&begin, &end, 32).await.expect("scan");
    assert_eq!(row_li.len(), 1);
    let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
    assert_eq!((parsed.tenant, parsed.db), (TENANT, DB));
    let (_, notification) = decode_notification(&row_li[0].1).expect("decode");
    assert_eq!(notification.payload(), "db2");

    let first_bucket = tso(60_000);
    let second_bucket = tso(120_000);
    buffer.notify("chan", "old").expect("old");
    commit_buffer(&mut buffer, &mut log, TENANT, DB, first_bucket, 1).expect("old");
    buffer.notify("chan", "new").expect("new");
    commit_buffer(&mut buffer, &mut log, TENANT, DB, second_bucket, 1).expect("new");
    assert_eq!(
      gc_before_bucket(&mut log, TENANT, DB, 2).await.expect("gc"),
      2
    );

    let row_li = log.scan(&begin, &end, 32).await.expect("scan after gc");
    assert_eq!(row_li.len(), 1);
    let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
    assert_eq!(parsed.bucket, 2);
    Ok::<(), Box<dyn StdError>>(())
  })
}

#[test]
fn hub_stamps_the_sender_pid_and_wakes_each_core_once() {
  let mut hub = hub();
  hub
    .subscribe(SessionId(1), 0, TENANT, DB, "chan")
    .expect("sub 1");
  hub
    .subscribe(SessionId(2), 1, TENANT, DB, "chan")
    .expect("sub 2");
  hub
    .subscribe(SessionId(3), 0, TENANT, DB, "other")
    .expect("sub 3");

  let first = change(
    tso(10_000),
    tso(10_001),
    row(tso(10_000), 0, 42, "chan", "first"),
  );
  let second = change(
    tso(10_002),
    tso(10_003),
    row(tso(10_002), 0, 43, "chan", "second"),
  );
  let report = hub.poll_batch(&batch(vec![first, second])).expect("poll");
  assert_eq!(report.delivered, 4);
  assert_eq!(report.woken_core_li, [0, 1]);
  assert_eq!(report.resolved_ts, Tso::new(u64::MAX));
  assert_eq!(hub.pending_cnt(SessionId(1)), 2);
  assert_eq!(hub.pending_cnt(SessionId(3)), 0);

  assert!(
    hub
      .ready_for_query(SessionId(1), ReadyTag::InTransaction)
      .is_empty()
  );
  assert_eq!(hub.pending_cnt(SessionId(1)), 2);
  let frame_li = hub.ready_for_query(SessionId(1), ReadyTag::Idle);
  assert_eq!(frame_li.len(), 2);
  assert_eq!(frame_li[0].notification().payload(), "first");
  assert_eq!(frame_li[1].notification().payload(), "second");
  assert_eq!(
    frame_li[0].pid, 42,
    "the 'A' frame carries the notifying sender's backend PID"
  );
  assert_eq!(frame_li[1].pid, 43);
  assert_eq!(hub.pending_cnt(SessionId(1)), 0);

  let encoded = frame_li[0].encode();
  assert_eq!(encoded[0], b'A');
  let total = i32::from_be_bytes(encoded[1..5].try_into().unwrap()) as usize;
  assert_eq!(total + 1, encoded.len(), "length excludes the tag byte");
  assert_eq!(i32::from_be_bytes(encoded[5..9].try_into().unwrap()), 42);

  // An empty batch delivers nothing.
  let report = hub.poll_batch(&batch(Vec::new())).expect("poll again");
  assert_eq!(report.delivered, 0);
  assert!(report.woken_core_li.is_empty());
}

#[test]
fn corrupt_row_is_skipped_without_dropping_earlier_frames() {
  let mut hub = hub();
  hub
    .subscribe(SessionId(1), 0, TENANT, DB, "chan")
    .expect("subscribe");
  let good = change(
    tso(20_000),
    tso(20_001),
    row(tso(20_000), 0, 7, "chan", "good"),
  );
  let mut corrupt = good.clone();
  corrupt.value = Some(vec![0xFF]);
  let trailing = change(
    tso(20_002),
    tso(20_003),
    row(tso(20_002), 0, 8, "chan", "after"),
  );
  let report = hub
    .poll_batch(&batch(vec![good, corrupt, trailing]))
    .expect("poll");
  assert_eq!(report.delivered, 2, "the corrupt row is skipped, not fatal");
  assert_eq!(report.woken_core_li, [0]);
  let frame_li = hub.ready_for_query(SessionId(1), ReadyTag::Idle);
  assert_eq!(frame_li.len(), 2);
  assert_eq!(frame_li[0].notification().payload(), "good");
  assert_eq!(frame_li[1].notification().payload(), "after");
}

#[test]
fn late_committing_transaction_is_delivered_in_commit_order() {
  let mut hub = hub();
  hub
    .subscribe(SessionId(1), 0, TENANT, DB, "chan")
    .expect("subscribe");
  // T2 starts later but commits first; T1 starts earlier and commits later.
  // A start_ts-keyed watermark would lose T1.
  let later_start = change(
    tso(200),
    tso(200),
    row(tso(200), 0, 5, "chan", "later start"),
  );
  let earlier_start = change(
    tso(100),
    tso(300),
    row(tso(100), 0, 6, "chan", "earlier start"),
  );
  let report = hub
    .poll_batch(&batch(vec![later_start, earlier_start]))
    .expect("poll");
  assert_eq!(report.delivered, 2);
  let frame_li = hub.ready_for_query(SessionId(1), ReadyTag::Idle);
  assert_eq!(frame_li.len(), 2);
  assert_eq!(frame_li[0].notification().payload(), "later start");
  assert_eq!(frame_li[1].notification().payload(), "earlier start");
}

#[test]
fn unsubscribe_and_disconnect_stop_delivery() {
  let mut hub = hub();
  hub
    .subscribe(SessionId(1), 0, TENANT, DB, "chan")
    .expect("sub 1");
  hub
    .subscribe(SessionId(2), 0, TENANT, DB, "chan")
    .expect("sub 2");
  assert_eq!(hub.subscriber_cnt(TENANT, DB, "chan"), 2);

  hub.unsubscribe(SessionId(1), TENANT, DB, "chan");
  assert_eq!(hub.subscriber_cnt(TENANT, DB, "chan"), 1);
  hub.disconnect(SessionId(2));
  assert_eq!(hub.subscriber_cnt(TENANT, DB, "chan"), 0);
  assert_eq!(
    hub.session_cnt(),
    1,
    "unsubscribe keeps the live session, disconnect removes it"
  );
  hub.disconnect(SessionId(1));
  assert_eq!(hub.session_cnt(), 0);

  let report = hub
    .poll_batch(&batch(vec![change(
      tso(30_000),
      tso(30_001),
      row(tso(30_000), 0, 2, "chan", "nobody"),
    )]))
    .expect("poll");
  assert_eq!(report.delivered, 0);
}

#[test]
fn session_queue_never_emits_mid_result_set() {
  let frame = NotificationFrame::new(
    9,
    Notification::new("chan", "payload").expect("notification"),
  );
  let mut queue = SessionNotifyQueue::new();
  queue.begin_result_set();
  queue.push(frame);
  assert!(queue.in_result_set());
  assert_eq!(queue.pending_cnt(), 1);
  assert!(
    queue
      .ready_for_query(ReadyTag::FailedTransaction)
      .is_empty()
  );
  queue.end_result_set();
  let out = queue.ready_for_query(ReadyTag::Idle);
  assert_eq!(out.len(), 1);
  assert!(!queue.in_result_set());
  assert_eq!(queue.pending_cnt(), 0);
}

#[test]
fn core_drain_hands_frames_to_the_owning_worker_only() {
  let mut hub = hub();
  hub
    .subscribe(SessionId(1), 0, TENANT, DB, "chan")
    .expect("core 0");
  hub
    .subscribe(SessionId(2), 1, TENANT, DB, "chan")
    .expect("core 1");
  let report = hub
    .poll_batch(&batch(vec![change(
      tso(60_000),
      tso(60_001),
      row(tso(60_000), 0, 3, "chan", "payload"),
    )]))
    .expect("poll");
  assert_eq!(report.delivered, 2);

  let frame_li = hub.drain_core_frame_li(0);
  assert_eq!(frame_li.len(), 1);
  assert_eq!(frame_li[0].0, SessionId(1));
  assert_eq!(hub.pending_cnt(SessionId(1)), 0);
  assert_eq!(
    hub.pending_cnt(SessionId(2)),
    1,
    "the other core keeps its frame"
  );
  // A core with no dirty sessions costs one lookup.
  assert!(hub.drain_core_frame_li(1).len() == 1);
  assert!(hub.drain_core_frame_li(0).is_empty());
}

#[test]
fn encode_and_decode_round_trip_sender_pid() {
  let notification = Notification::new("chan", "payload").expect("notification");
  let raw = encode_notification(77, &notification);
  let (sender_pid, decoded) = decode_notification(&raw).expect("decode");
  assert_eq!(sender_pid, 77);
  assert_eq!(decoded, notification);
}
