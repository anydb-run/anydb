//! `NOTIFY` transaction overlay, durable log, GC, fan-out and protocol boundaries.

use std::sync::{
  Arc,
  atomic::{AtomicUsize, Ordering},
};

use anydb_base::{DatabaseId, TenantId};
use anydb_fts::{
  Error,
  notify::{
    MemNotifyLog, NOTIFY_CHANNEL_MAX, NOTIFY_PAYLOAD_MAX, Notification, NotificationFrame,
    NotifyBuffer, NotifyHub, NotifyLogStore, ReadyTag, SessionId, SessionNotifyQueue,
    commit_buffer, decode_notification, gc_before_bucket, notify_log_key, notify_scan_bounds,
    parse_notify_log_key,
  },
};
use hio::RemoteWake;
use hio_mesh::WakeMatrix;

const TENANT: TenantId = TenantId(1);
const DB: DatabaseId = DatabaseId(2);

/// TSO value of one physical millisecond count.
fn tso(physical_ms: u64) -> u64 {
  physical_ms << 18
}

/// Wake handle counting reactor wake-ups across cloned probes.
#[derive(Clone, Default)]
#[expect(
  clippy::disallowed_types,
  reason = "the test wake probe shares one counter across simulated worker cores"
)]
struct CountWake {
  cnt: Arc<AtomicUsize>,
}

#[expect(
  clippy::disallowed_types,
  reason = "the test wake probe shares one counter across simulated worker cores"
)]
impl CountWake {
  fn new() -> Self {
    Self {
      cnt: Arc::new(AtomicUsize::new(0)),
    }
  }

  fn cnt(&self) -> usize {
    self.cnt.load(Ordering::Relaxed)
  }
}

impl RemoteWake for CountWake {
  fn wake(&self) -> hio::IoResult<()> {
    self.cnt.fetch_add(1, Ordering::Relaxed);
    Ok(())
  }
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
  let committed = buffer.commit();
  assert_eq!(committed.len(), 1);
  assert_eq!(committed[0].payload(), "a");
}

#[test]
fn rollback_writes_nothing_and_commit_writes_atomically() {
  let mut log = MemNotifyLog::new();
  let start_ts = tso(1_000);
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "lost").expect("stage");
  buffer.savepoint("sp").expect("savepoint");
  buffer.notify("chan", "also lost").expect("stage");
  assert_eq!(buffer.rollback_to_savepoint("sp").expect("rollback"), 1);
  buffer.rollback();
  let committed = commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts).expect("commit");
  assert_eq!(committed.cnt, 0);
  assert!(log.is_empty());

  buffer.notify("chan", "kept").expect("stage");
  let committed = commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts).expect("commit");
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
}

#[test]
fn durable_log_is_isolated_by_tenant_and_database() {
  let mut log = MemNotifyLog::new();
  let other_db = DatabaseId(3);
  let start_ts = tso(4_000);
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "db2").expect("db2");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, start_ts).expect("commit db2");
  buffer.notify("chan", "db3").expect("db3");
  commit_buffer(&mut buffer, &mut log, TENANT, other_db, start_ts).expect("commit db3");

  let (begin, end) = notify_scan_bounds(TENANT, DB, 0);
  let row_li = log.scan(&begin, &end).expect("scan");
  assert_eq!(row_li.len(), 1);
  let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
  assert_eq!((parsed.tenant, parsed.db), (TENANT, DB));
  assert_eq!(decode_notification(&row_li[0].1).unwrap().payload(), "db2");

  // GC of db2 leaves db3 untouched even with the same tenant and timestamp.
  let first_bucket = tso(60_000);
  let second_bucket = tso(120_000);
  buffer.notify("chan", "old").expect("old");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, first_bucket).expect("old");
  buffer.notify("chan", "new").expect("new");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, second_bucket).expect("new");
  assert_eq!(gc_before_bucket(&mut log, TENANT, DB, 2).expect("gc"), 2);

  let row_li = log.scan(&begin, &end).expect("scan after gc");
  assert_eq!(row_li.len(), 1);
  let parsed = parse_notify_log_key(&row_li[0].0).expect("parse");
  assert_eq!(parsed.bucket, 2);
}

#[test]
fn hub_never_replays_startup_history_and_wakes_once() {
  let wake0 = CountWake::new();
  let wake1 = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake0.clone(), wake1.clone()]).expect("matrix");
  let now = tso(10_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub.subscribe(SessionId(1), 0, 42, "chan").expect("sub 1");
  hub.subscribe(SessionId(2), 1, 43, "chan").expect("sub 2");
  hub.subscribe(SessionId(3), 0, 44, "other").expect("sub 3");

  let mut log = MemNotifyLog::new();
  let mut buffer = NotifyBuffer::new();
  // History before the subscription point must never reach a client.
  buffer.notify("chan", "history").expect("history");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now - tso(10)).expect("stage history");
  // Two live events after startup.
  buffer.notify("chan", "first").expect("first");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(1)).expect("stage first");
  buffer.notify("chan", "second").expect("second");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(2)).expect("stage second");

  assert!(hub.prepare_sleep(0, || false).expect("arm core 0"));
  assert!(hub.prepare_sleep(1, || false).expect("arm core 1"));
  let report = hub.poll(&mut log).expect("poll");
  assert_eq!(report.delivered, 4);
  assert_eq!(report.woken_core_li, [0, 1]);
  assert_eq!(wake0.cnt(), 1, "one wake per core per poll");
  assert_eq!(wake1.cnt(), 1);
  assert_eq!(hub.pending_cnt(SessionId(1)), 2);
  assert_eq!(hub.pending_cnt(SessionId(3)), 0);

  // Frames wait until the idle boundary; a transaction boundary keeps them.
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
  assert_eq!(frame_li[0].pid, 42);
  assert_eq!(hub.pending_cnt(SessionId(1)), 0);

  let encoded = frame_li[0].encode();
  assert_eq!(encoded[0], b'A');
  let total = i32::from_be_bytes(encoded[1..5].try_into().unwrap()) as usize;
  assert_eq!(total + 1, encoded.len(), "length excludes the tag byte");
  assert_eq!(i32::from_be_bytes(encoded[5..9].try_into().unwrap()), 42);

  // A second poll sees nothing new and issues no wake.
  let report = hub.poll(&mut log).expect("poll again");
  assert_eq!(report.delivered, 0);
  assert_eq!(wake0.cnt(), 1);
}

#[test]
fn rollback_delivers_nothing_and_commit_delivers() {
  let wake = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake.clone()]).expect("matrix");
  let now = tso(20_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub
    .subscribe(SessionId(1), 0, 7, "chan")
    .expect("subscribe");
  let mut log = MemNotifyLog::new();

  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "rolled back").expect("stage");
  buffer.rollback();
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(1)).expect("commit");
  assert_eq!(hub.poll(&mut log).expect("poll").delivered, 0);
  assert_eq!(wake.cnt(), 0);

  buffer.notify("chan", "committed").expect("stage");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(2)).expect("commit");
  assert!(hub.prepare_sleep(0, || false).expect("arm core"));
  let report = hub.poll(&mut log).expect("poll");
  assert_eq!(report.delivered, 1, "exactly the committed event");
  assert_eq!(wake.cnt(), 1);
  let frame_li = hub.ready_for_query(SessionId(1), ReadyTag::Idle);
  assert_eq!(frame_li.len(), 1);
  assert_eq!(frame_li[0].notification().payload(), "committed");
}

#[test]
fn unsubscribe_and_disconnect_stop_delivery() {
  let wake = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake]).expect("matrix");
  let now = tso(30_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub.subscribe(SessionId(1), 0, 1, "chan").expect("sub 1");
  hub.subscribe(SessionId(2), 0, 2, "chan").expect("sub 2");
  assert_eq!(hub.subscriber_cnt("chan"), 2);

  hub.unsubscribe(SessionId(1), "chan");
  assert_eq!(hub.subscriber_cnt("chan"), 1);
  hub.disconnect(SessionId(2));
  assert_eq!(hub.subscriber_cnt("chan"), 0);

  let mut log = MemNotifyLog::new();
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "nobody").expect("stage");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(1)).expect("commit");
  assert_eq!(hub.poll(&mut log).expect("poll").delivered, 0);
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
fn late_committing_transaction_is_not_skipped() {
  let wake = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake]).expect("matrix");
  let now = tso(50_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub
    .subscribe(SessionId(1), 0, 5, "chan")
    .expect("subscribe");
  let mut log = MemNotifyLog::new();
  let mut buffer = NotifyBuffer::new();

  // A transaction that starts later commits first.
  buffer.notify("chan", "later start").expect("stage");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(2)).expect("commit T2");
  assert_eq!(hub.poll(&mut log).expect("poll T2").delivered, 1);

  // Its key sorts before T2, but it commits after T2: a key-order watermark
  // would skip it forever.
  buffer.notify("chan", "earlier start").expect("stage");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(1)).expect("commit T1");
  assert_eq!(hub.poll(&mut log).expect("poll T1").delivered, 1);

  let frame_li = hub.ready_for_query(SessionId(1), ReadyTag::Idle);
  assert_eq!(frame_li.len(), 2);
  assert_eq!(frame_li[1].notification().payload(), "earlier start");
}

#[test]
fn advancing_the_safe_horizon_prunes_delivered_keys() {
  let wake = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake]).expect("matrix");
  let now = tso(70_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub
    .subscribe(SessionId(1), 0, 3, "chan")
    .expect("subscribe");
  let mut log = MemNotifyLog::new();
  let mut buffer = NotifyBuffer::new();
  for offset in 1..=8 {
    buffer.notify("chan", "event").expect("stage");
    commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(offset)).expect("commit");
  }
  assert_eq!(hub.poll(&mut log).expect("poll").delivered, 8);
  assert_eq!(hub.delivered_cnt(), 8);

  // A horizon at offset 5 prunes the four keys below it; `poll` starts its
  // next scan at the advanced watermark and can never see them again.
  assert_eq!(hub.advance_since_ts(now + tso(5)), 4);
  assert_eq!(hub.delivered_cnt(), 4);
  assert_eq!(hub.since_ts(), now + tso(5));
  assert_eq!(hub.poll(&mut log).expect("poll after advance").delivered, 0);

  // Advancing past every event empties the deduplication set.
  assert_eq!(hub.advance_since_ts(now + tso(9)), 4);
  assert_eq!(hub.delivered_cnt(), 0);
  assert_eq!(hub.poll(&mut log).expect("poll past horizon").delivered, 0);

  // The watermark never moves backwards.
  assert_eq!(hub.advance_since_ts(now), 0);
  assert_eq!(hub.since_ts(), now + tso(9));
}

#[test]
fn core_drain_hands_frames_to_the_owning_worker() {
  let wake = CountWake::new();
  let matrix = WakeMatrix::new(vec![wake.clone(), wake]).expect("matrix");
  let now = tso(60_000);
  let mut hub = NotifyHub::new(TENANT, DB, now, matrix);
  hub.subscribe(SessionId(1), 0, 1, "chan").expect("core 0");
  hub.subscribe(SessionId(2), 1, 2, "chan").expect("core 1");
  let mut log = MemNotifyLog::new();
  let mut buffer = NotifyBuffer::new();
  buffer.notify("chan", "payload").expect("stage");
  commit_buffer(&mut buffer, &mut log, TENANT, DB, now + tso(1)).expect("commit");
  let report = hub.poll(&mut log).expect("poll");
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
}
