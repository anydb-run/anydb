//! Lease renewal, fencing and creation-identity checks.

use core::{
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::time::Duration;

use anydb_tuple::RowKeyAad;
use hio_exec::set_wall_clock_us;

use super::*;

fn slot_state(name: &str) -> SlotState {
  SlotState::try_new(name, "pgoutput", 0).expect("valid slot state")
}

#[test]
fn maintain_installs_the_gc_safe_point_after_the_slot_cas() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot
    .acknowledge(LsnTsoCodec::commit_lsn(200))
    .expect("confirmed");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(2_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime
    .block_on(Box::pin(sink.maintain()))
    .expect("maintain");
  let safe_li = backend.safe_li();
  assert_eq!(safe_li.len(), 1);
  assert_eq!(safe_li[0].1, 199);
}

#[test]
fn confirm_skips_writes_when_flush_lsn_does_not_advance() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 30_000;
  let initial_lsn = LsnTsoCodec::commit_lsn(200);
  let mut slot = slot_state("slot_r18c6");
  slot.acknowledge(initial_lsn).expect("ack");
  slot
    .acquire(cfg.owner_id, 1, cfg.lease_ttl_ms)
    .expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(100));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime
    .block_on(Box::pin(sink.maintain()))
    .expect("initial maintain");
  let safe_after_maintain = backend.safe_cnt();
  assert_eq!(safe_after_maintain, 1);

  let mut frame = Vec::with_capacity(34);
  frame.push(b'r');
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&initial_lsn.to_be_bytes());
  frame.extend_from_slice(&0_i64.to_be_bytes());
  frame.push(0);
  for _ in 0..5 {
    runtime
      .block_on(Box::pin(sink.on_standby_status(&frame)))
      .expect("unchanged standby status");
  }
  assert_eq!(
    backend.safe_cnt(),
    safe_after_maintain,
    "unchanged flush_lsn inside renewal window must not write the GC safe point"
  );
}

fn tso_at(physical_ms: u64) -> u64 {
  Tso::compose(physical_ms, 0).expect("tso").get()
}

#[test]
fn maintain_renews_a_lease_before_expiry() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 1_000;
  let owner = cfg.owner_id;
  let mut slot = slot_state("slot_a");
  slot.acquire(owner, 100, cfg.lease_ttl_ms).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(1_099));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  runtime
    .block_on(Box::pin(sink.maintain()))
    .expect("renew before expiry");
  let persisted = backend.slot("slot_a");
  assert_eq!(persisted.lease_until_ms, 2_099);
  assert_eq!(persisted.lease_epoch, 1);
  assert_eq!(persisted.lease_owner, owner);
  assert_eq!(backend.safe_cnt(), 1);
}

#[test]
fn maintain_rejects_an_expired_lease_without_moving_progress() {
  let runtime = MockRuntime::new().expect("runtime");
  for expired_ms in [1_100_u64, 1_101] {
    let backend = MockBackend::new();
    let mut cfg = config();
    cfg.lease_ttl_ms = 1_000;
    let mut slot = slot_state("slot_a");
    slot
      .acknowledge(LsnTsoCodec::commit_lsn(200))
      .expect("confirmed");
    slot
      .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
      .expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
    let result = runtime.block_on(Box::pin(sink.maintain()));
    assert!(
      matches!(result, Err(Error::LeaseFenced(..))),
      "maintain at {expired_ms}"
    );
    assert_eq!(
      backend.slot("slot_a").encode().expect("encode slot"),
      original
    );
    assert_eq!(backend.safe_cnt(), 0);
  }
}

#[test]
fn feedback_rejects_an_expired_lease_without_moving_progress() {
  let runtime = MockRuntime::new().expect("runtime");
  for expired_ms in [1_100_u64, 1_101] {
    let backend = MockBackend::new();
    let mut cfg = config();
    cfg.lease_ttl_ms = 1_000;
    let mut slot = slot_state("slot_a");
    slot
      .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
      .expect("acquire");
    let original = slot.encode().expect("encode slot");
    backend.seed_slot(&slot);
    backend.set_tso(tso_at(expired_ms));
    let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
    sink.begin_txn(300, 299, false).expect("begin");
    sink.commit_txn(300).expect("commit");
    let mut body = Vec::new();
    let flush_lsn = LsnTsoCodec::commit_lsn(300);
    ReplMsg::StandbyStatusUpdate {
      write_lsn: flush_lsn,
      flush_lsn,
      apply_lsn: flush_lsn,
      reply_time: 0,
      reply_requested: false,
    }
    .encode(&mut body)
    .expect("encode status");
    let result = runtime.block_on(Box::pin(sink.on_standby_status(&body)));
    assert!(
      matches!(result, Err(Error::LeaseFenced(..))),
      "feedback at {expired_ms}"
    );
    assert_eq!(
      backend.slot("slot_a").encode().expect("encode slot"),
      original
    );
    assert_eq!(backend.safe_cnt(), 0);
  }
}

#[test]
fn fenced_maintain_never_touches_the_gc_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(2_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  backend.fail_next_cas();
  let result = runtime.block_on(Box::pin(sink.maintain()));
  assert!(matches!(result, Err(Error::LeaseFenced(..))));
  assert_eq!(backend.safe_cnt(), 0);
}

#[test]
fn fenced_finish_keeps_the_new_owner_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  // The guarded delete loses the race with a new owner.
  backend.fail_next_atomic();
  let result = runtime.block_on(Box::pin(sink.persist_finish()));
  assert!(matches!(result, Err(Error::LeaseFenced(..))));
  assert!(backend.delete_li().is_empty());
  assert!(backend.slot("slot_a").temporary);
}

#[test]
fn fenced_drop_keeps_the_new_owner_safe_point() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.fail_next_atomic();
  runtime.block_on(Box::pin(async {
    let sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
    drop(sink);
    hio::yield_now().await;
  }));
  assert!(backend.delete_li().is_empty());
  assert!(backend.slot("slot_a").temporary);
}

#[test]
fn dropped_sink_preserves_advanced_confirmed_position() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(1_000);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  let key = row_key();
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &key);
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0, aad).expect("encode row");
  let mut last_lsn = 0;
  for commit_ts in [100_u64, 200, 300] {
    let commit_ts_u32 = u32::try_from(commit_ts).expect("u32");
    let mutation = LogicalMutation {
      table_id: SpiTableId::new(4_096),
      key: &key,
      change: MutationChange::Put(&value),
      old_value: None,
      start_ts: CommitTs::from_part(0, commit_ts_u32 - 1),
      commit_ts: CommitTs::from_part(0, commit_ts_u32),
      origin: CdcOrigin::Local,
    };
    let batch = LogicalBatch {
      engine: EngineId::PG,
      tenant_id: TenantId::new(1).expect("tenant"),
      db_id: SpiDatabaseId::new(1),
      resolved_ts: CommitTs::from_part(0, commit_ts_u32),
      mutation_li: slice::from_ref(&mutation),
    };
    runtime.block_on(Box::pin(async {
      sink.encode_batch(&batch).await.expect("encode batch");
      last_lsn = LsnTsoCodec::end_lsn(commit_ts);
      let mut body = Vec::new();
      ReplMsg::StandbyStatusUpdate {
        write_lsn: last_lsn,
        flush_lsn: last_lsn,
        apply_lsn: last_lsn,
        reply_time: 0,
        reply_requested: false,
      }
      .encode(&mut body)
      .expect("encode status");
      sink.on_standby_status(&body).await.expect("standby status");
    }));
  }
  assert_eq!(backend.slot("slot_a").confirmed_flush_lsn, last_lsn);
  runtime.block_on(Box::pin(async {
    drop(sink);
    for _ in 0..8 {
      hio::yield_now().await;
    }
  }));
  let released = backend.slot("slot_a");
  assert_eq!(released.lease_owner, 0);
  assert_eq!(released.confirmed_flush_lsn, last_lsn);
  assert_eq!(released.confirmed_commit_ts, 300);
}

#[test]
fn cancelled_resumed_transaction_never_fabricates_a_commit() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let slot = slot_state("slot_a");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend, config(), slot, setup()).expect("sink");
  let key = row_key();
  let aad = RowKeyAad::new(KeyspaceId::new(3).expect("ks"), &key);
  let value = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Int8(7))], 0, aad).expect("encode row");
  let mutation = LogicalMutation {
    table_id: SpiTableId::new(4_096),
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: CommitTs::from_part(0, 10),
    commit_ts: CommitTs::from_part(0, 100),
    origin: CdcOrigin::Local,
  };
  let abort = AbortSource::new();
  let first_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 50),
    mutation_li: slice::from_ref(&mutation),
  };
  let first_body_li = runtime.block_on(Box::pin(async {
    sink
      .encode_batch_abortable(&first_batch, Some(&abort.token()))
      .await
      .expect("encode")
      .expect("frames")
  }));
  let first_message_li = frame_message_li(&first_body_li);
  assert!(matches!(
    first_message_li.first(),
    Some(PgOutputMsg::Begin { .. })
  ));
  assert!(
    first_message_li
      .iter()
      .all(|message| !matches!(message, PgOutputMsg::Commit { .. }))
  );

  // The next batch continues the same transaction, but the session is already
  // cancelled. A synthetic `Commit` would make the subscriber apply only half
  // of it, so the stream must fail and be replayed instead.
  abort.abort();
  let second_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::new(1).expect("tenant"),
    db_id: SpiDatabaseId::new(1),
    resolved_ts: CommitTs::from_part(0, 100),
    mutation_li: slice::from_ref(&mutation),
  };
  let err = runtime
    .block_on(Box::pin(async {
      sink
        .encode_batch_abortable(&second_batch, Some(&abort.token()))
        .await
    }))
    .expect_err("the open transaction must not be committed");
  assert!(
    matches!(err, Error::Protocol(_)),
    "expected Protocol cancellation error, got {err:?}"
  );
  assert_eq!(sink.queued_cnt(), 0);
}

#[test]
fn dropped_sink_cleanup_checks_the_creation_identity() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.owner_id = 11;
  let mut slot = slot_state("slot_a");
  slot.temporary = true;
  slot.session_id = 11;
  slot.acquire(11, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup()).expect("sink");

  // A replacement temporary slot reuses the name, session and lease epoch but
  // carries a fresh creation generation.
  let mut replaced = slot_state("slot_a");
  replaced.temporary = true;
  replaced.session_id = 11;
  replaced.lease_epoch = slot.lease_epoch;
  replaced.lease_owner = slot.lease_owner;
  assert_ne!(replaced.creation_gen, slot.creation_gen);
  backend.seed_slot(&replaced);
  runtime.block_on(Box::pin(async {
    drop(sink);
    for _ in 0..8 {
      hio::yield_now().await;
    }
  }));
  assert_eq!(backend.slot("slot_a"), replaced);
  assert!(backend.delete_li().is_empty());
}

#[test]
fn fenced_finish_checks_the_creation_identity() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.owner_id = 11;
  let mut slot = slot_state("slot_a");
  slot.temporary = true;
  slot.session_id = 11;
  slot.acquire(11, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot.clone(), setup()).expect("sink");

  let mut replaced = slot_state("slot_a");
  replaced.temporary = true;
  replaced.session_id = 11;
  replaced.lease_epoch = slot.lease_epoch;
  replaced.lease_owner = slot.lease_owner;
  backend.seed_slot(&replaced);
  runtime
    .block_on(Box::pin(sink.persist_finish()))
    .expect("finish");
  assert_eq!(backend.slot("slot_a"), replaced);
  assert!(backend.delete_li().is_empty());
}

#[test]
fn persistent_fenced_finish_returns_lease_fenced_and_preserves_persisted_progress() {
  let runtime = MockRuntime::new().expect("runtime");

  // 1. Preemption between `get` and `compare_and_put` on a persistent slot
  //    must return `Error::LeaseFenced` and disarm `Drop` without extra `get`.
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_a");
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  backend.fail_next_cas();
  let res = runtime.block_on(Box::pin(sink.persist_finish()));
  assert!(matches!(res, Err(Error::LeaseFenced(..))));
  let gets_after = backend.get_cnt();
  runtime.block_on(Box::pin(async {
    drop(sink);
    for _ in 0..4 {
      hio::yield_now().await;
    }
  }));
  assert_eq!(backend.get_cnt(), gets_after);

  // 2. Successful persistent finish releases the freshly read `persisted` row
  //    so confirmed progress never regresses to an earlier `self.slot` snapshot.
  let backend2 = MockBackend::new();
  let cfg2 = config();
  let mut stale_slot = slot_state("slot_b");
  stale_slot
    .acquire(cfg2.owner_id, 1, 10_000_000)
    .expect("acquire");
  let mut advanced = stale_slot.clone();
  let advanced_lsn = LsnTsoCodec::end_lsn(500);
  advanced.acknowledge(advanced_lsn).expect("ack");
  backend2.seed_slot(&advanced);
  let mut sink2 = PgReplSink::new(backend2.clone(), cfg2, stale_slot, setup()).expect("sink");
  runtime
    .block_on(Box::pin(sink2.persist_finish()))
    .expect("finish");
  let released = backend2.slot("slot_b");
  assert_eq!(released.lease_owner, 0);
  assert_eq!(released.confirmed_flush_lsn, advanced_lsn);
  assert_eq!(released.confirmed_commit_ts, 500);
}

#[test]
fn temporary_finish_safe_point_error_propagates_without_extra_drop_get() {
  let runtime = MockRuntime::new().expect("runtime");

  // 1. Transient `delete_service_safe_point` failure recovers via bounded retry
  //    without leaking the GC safe point, and keeps `Drop` disarmed.
  let backend_transient = MockBackend::new();
  let cfg_transient = config();
  let mut slot_transient = slot_state("slot_tmp_retry");
  slot_transient.temporary = true;
  slot_transient
    .acquire(cfg_transient.owner_id, 1, 10_000_000)
    .expect("acquire");
  backend_transient.seed_slot(&slot_transient);
  let mut sink_transient = PgReplSink::new(
    backend_transient.clone(),
    cfg_transient,
    slot_transient,
    setup(),
  )
  .expect("sink");
  backend_transient.fail_delete_safe_point(1);

  runtime
    .block_on(Box::pin(sink_transient.persist_finish()))
    .expect("transient safe point delete failure must recover via bounded retry");
  assert_eq!(backend_transient.delete_li().len(), 1);
  let gets_after_transient = backend_transient.get_cnt();
  runtime.block_on(Box::pin(async {
    drop(sink_transient);
    for _ in 0..4 {
      hio::yield_now().await;
    }
  }));
  assert_eq!(
    backend_transient.get_cnt(),
    gets_after_transient,
    "Drop must stay disarmed after temporary slot deletion"
  );

  // 2. Exhausted retries still propagate the failure and keep `Drop` disarmed.
  let backend = MockBackend::new();
  let cfg = config();
  let mut slot = slot_state("slot_tmp");
  slot.temporary = true;
  slot.acquire(cfg.owner_id, 1, 10_000_000).expect("acquire");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");
  backend.fail_delete_safe_point(4);

  let err = runtime
    .block_on(Box::pin(sink.persist_finish()))
    .expect_err("safe point delete failure past bounded retries must propagate");
  assert!(matches!(err, Error::Protocol(_)));
  assert!(backend.delete_li().is_empty());

  let gets_after_finish = backend.get_cnt();
  runtime.block_on(Box::pin(async {
    drop(sink);
    for _ in 0..4 {
      hio::yield_now().await;
    }
  }));
  assert_eq!(
    backend.get_cnt(),
    gets_after_finish,
    "Drop must stay disarmed after temporary slot deletion"
  );
}

#[test]
fn maintain_throttle_survives_wall_clock_rollback() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 3_000;
  let mut slot = slot_state("slot_wall");
  slot
    .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
    .expect("acquire");
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(200));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");

  runtime.block_on(Box::pin(async {
    set_wall_clock_us(10_000_000);
    sink.maintain().await.expect("initial maintain");
  }));
  assert_eq!(backend.slot("slot_wall").lease_until_ms, 3_200);
  assert_eq!(backend.safe_cnt(), 1);

  runtime.block_on(Box::pin(async {
    set_wall_clock_us(1_000_000);
  }));
  runtime.driver().advance_clock(Duration::from_millis(1_100));
  backend.set_tso(tso_at(2_000));
  runtime.block_on(Box::pin(async {
    sink.maintain().await.expect("maintain after rollback");
  }));
  assert_eq!(backend.slot("slot_wall").lease_until_ms, 5_000);
  assert_eq!(backend.safe_cnt(), 2);
}

#[test]
fn keepalive_throttle_survives_wall_clock_rollback() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 3_000;
  let slot = slot_state("slot_keepalive_wall");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend, cfg, slot, setup()).expect("sink");

  runtime.block_on(Box::pin(async {
    set_wall_clock_us(10_000_000);
    assert!(sink.queue_keepalive().expect("initial keepalive"));
    assert!(!sink.queue_keepalive().expect("throttled keepalive"));
    while sink.pop_queued().is_some() {}
  }));

  runtime.block_on(Box::pin(async {
    set_wall_clock_us(1_000_000);
  }));
  runtime.driver().advance_clock(Duration::from_millis(1_100));
  runtime.block_on(Box::pin(async {
    assert!(sink.queue_keepalive().expect("keepalive after rollback"));
  }));
}

/// Polls one `maintain` call while no executor context owns the thread.
///
/// The clock read is the first statement of `maintain`, so a missing clock
/// resolves the future on its first poll without any pending await.
fn poll_maintain_without_executor<B: ReplBackend + 'static>(
  sink: &mut PgReplSink<B>,
) -> Result<()> {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(sink.maintain());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(result) => result,
    Poll::Pending => panic!("maintain must resolve before awaiting on a missing clock"),
  }
}

#[test]
fn maintain_rejects_a_missing_clock_without_locking_the_renewal_throttle() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 3_000;
  let mut slot = slot_state("slot_clock");
  slot
    .acquire(cfg.owner_id, 100, cfg.lease_ttl_ms)
    .expect("acquire");
  let lease_until_ms = slot.lease_until_ms;
  backend.seed_slot(&slot);
  backend.set_tso(tso_at(200));
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");

  // No executor context is entered here, so the monotonic clock is unavailable.
  // The failure must not store a zero timestamp that would freeze the throttle.
  let err = poll_maintain_without_executor(&mut sink).expect_err("clock unavailable");
  assert!(
    matches!(err, Error::ClockUnavailable),
    "expected ClockUnavailable, got {err:?}"
  );
  assert_eq!(backend.slot("slot_clock").lease_until_ms, lease_until_ms);
  assert_eq!(backend.safe_cnt(), 0);

  runtime
    .block_on(Box::pin(sink.maintain()))
    .expect("renewal once the clock is available");
  assert_eq!(backend.slot("slot_clock").lease_until_ms, 3_200);
  assert_eq!(backend.safe_cnt(), 1);

  // The recorded timestamp is a real clock reading, so the next tick throttles.
  runtime
    .block_on(Box::pin(sink.maintain()))
    .expect("throttled maintain");
  assert_eq!(backend.slot("slot_clock").lease_until_ms, 3_200);
  assert_eq!(backend.safe_cnt(), 1);
}

#[test]
fn keepalive_rejects_a_missing_clock_without_locking_the_heartbeat_throttle() {
  let runtime = MockRuntime::new().expect("runtime");
  let backend = MockBackend::new();
  let mut cfg = config();
  cfg.lease_ttl_ms = 3_000;
  let slot = slot_state("slot_clock_keepalive");
  backend.seed_slot(&slot);
  let mut sink = PgReplSink::new(backend.clone(), cfg, slot, setup()).expect("sink");

  // No executor context is entered here, so no keepalive may queue a frame and
  // no zero timestamp may reach the heartbeat throttle.
  let err = sink.queue_keepalive().expect_err("clock unavailable");
  assert!(
    matches!(err, Error::ClockUnavailable),
    "expected ClockUnavailable, got {err:?}"
  );
  assert_eq!(sink.queued_cnt(), 0);

  runtime.block_on(Box::pin(async {
    assert!(
      sink
        .queue_keepalive()
        .expect("keepalive once the clock is available")
    );
  }));
  assert_eq!(sink.queued_cnt(), 1);

  // The stored heartbeat timestamp is a real clock reading, so an immediate
  // retry stays throttled instead of firing on every tick.
  runtime.block_on(Box::pin(async {
    assert!(!sink.queue_keepalive().expect("throttled keepalive"));
  }));
  assert_eq!(sink.queued_cnt(), 1);
}
