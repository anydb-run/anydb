//! Fail-closed security regression tests covering KV/decode error propagation
//! across quota-group resolution, submit-sender checks, usage/rollup/cert scans,
//! outbox blob metering, and IPv6 FCrDNS EHLO derivation.

#[cfg(feature = "send")]
use core::net::Ipv4Addr;
use core::{
  cell::Cell,
  future::Future,
  hint::spin_loop,
  mem,
  net::{IpAddr, Ipv6Addr},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  CreateAccountReq, DkimKeyring, MailPlane, OUTBOX_DELIVERED, QUOTA_MEMBER_DOMAIN,
  UpsertQuotaGroupReq,
};
#[cfg(feature = "send")]
use anydb_mail_core::{Error as MailCoreErr, OUTBOX_FAILED};
use anydb_mail_route::{AttemptOutcome, MailOutboxScheduler, SchedulerCfg};
use anydb_mail_server::{
  Error, MailCertStore, MailServer, MailServerConfig, MailUsageDelta, MailUsageSink,
  OutboxAttemptCompleteReq, SubmitTxReq, fold_mail_usage_to_rollup, query_mail_usage_subtree,
  resolve_quota_group_id,
};
#[cfg(feature = "send")]
use anydb_mail_server::{OutboxSendResultsReq, helo_for_source, try_helo_for_source};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_rel_sys::{USAGE_DELTA_SCHEMA, UsageDeltaRow};
use anydb_spi_kv::{
  CdcEvent, CdcOp, KeyRange, KvBatch, KvErr, KvResult, KvStore, KvTxn, ScanStatus, ShardFence,
  VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelRow, RowBuilder, RowKeyAad, rel_table_range, static_row_key};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{DeadlineMs, EngineId, Epoch, HlcTs, KeyspaceId, TenantId};
#[cfg(feature = "send")]
use hio_smtp::{EnvelopeVerdict, RcptSendResult, SendOutcome, SmtpDeliverSpi, SmtpOutboundSpi};

mod support;
use support::TestNoopEmitter;

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x99)),
    2525,
  )
}

#[derive(Clone, Default)]
struct RecordingSink {
  deltas: Rc<RefCell<Vec<MailUsageDelta>>>,
}

impl RecordingSink {
  fn take(&self) -> Vec<MailUsageDelta> {
    mem::take(&mut *self.deltas.borrow_mut())
  }
}

impl MailUsageSink for RecordingSink {
  fn record(&self, delta: MailUsageDelta) {
    self.deltas.borrow_mut().push(delta);
  }
}

#[derive(Clone)]
struct FaultKv<B> {
  inner: B,
  fail_on_begin_nth: Rc<Cell<Option<usize>>>,
  begin_seq: Rc<Cell<usize>>,
}

impl<B> FaultKv<B> {
  fn new(inner: B) -> Self {
    Self {
      inner,
      fail_on_begin_nth: Rc::new(Cell::new(None)),
      begin_seq: Rc::new(Cell::new(0)),
    }
  }

  fn fail_next_begin_at(&self, nth: usize) {
    self.begin_seq.set(0);
    self.fail_on_begin_nth.set(Some(nth));
  }

  fn clear_fault(&self) {
    self.fail_on_begin_nth.set(None);
    self.begin_seq.set(0);
  }
}

impl<B: KvStore> KvStore for FaultKv<B> {
  type Txn = B::Txn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    let cur = self.begin_seq.get().saturating_add(1);
    self.begin_seq.set(cur);
    if self.fail_on_begin_nth.get() == Some(cur) {
      return Err(KvErr::Unavailable(Box::from("injected kv outage")));
    }
    self.inner.begin(deadline).await
  }
}

#[test]
fn quota_group_resolution_propagates_errors_without_poisoning_cache() {
  block_on(Box::pin(async {
    let kv = FaultKv::new(MemKvStore::new());
    let plane = MailPlane::new(kv.clone(), MemObjStore::new()).expect("plane");
    let tid = TenantId::new(2).expect("tid");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    let acct = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"alice-pass",
        principal_id: Some(7),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    let grp = plane
      .upsert_quota_group(&UpsertQuotaGroupReq {
        tenant_id: tid,
        group_id: None,
        group_name: "g1",
        daily_send_limit: 0,
        daily_send_byte_limit: 0,
        daily_forward_limit: 0,
        burst_per_min: 0,
        reset_tz_offset_min: 0,
        enabled: true,
        now_ms: 4,
      })
      .await
      .expect("group");
    plane
      .assign_quota_group(tid, QUOTA_MEMBER_DOMAIN, dom.domain_id, grp.group_id, 5)
      .await
      .expect("assign");

    // 1. Direct `resolve_quota_group_id` propagates KV outage instead of returning `0`.
    kv.fail_next_begin_at(1);
    let err = resolve_quota_group_id(&plane, tid, dom.domain_id, Some(acct.account_id))
      .await
      .expect_err("kv outage must propagate");
    assert!(matches!(err, Error::Rel(_)));
    kv.clear_fault();

    let sink = RecordingSink::default();
    let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("server")
      .with_usage_sink(sink.clone())
      .with_bucket_resource_id(1);
    let principal = srv
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    // 2. Transient failure inside `resolve_cached_quota_group` (4th begin in `check_send_gate`)
    // propagates and does NOT cache `0` in `quota_group_cache`.
    kv.fail_next_begin_at(4);
    assert!(srv.check_send_gate(&principal).await.is_err());
    kv.clear_fault();

    srv
      .check_send_gate(&principal)
      .await
      .expect("recovery succeeds");
    let mut tx = srv.begin_submit_tx(SubmitTxReq {
      peer: peer_v6(),
      helo: "c.example",
      sender: "alice@example.com",
      rcpt_li: vec!["dest@outside.example".to_owned()],
      principal,
      tls_used: true,
    });
    srv
      .append_chunk(&mut tx, b"From: alice@example.com\r\nSubject: q\r\n\r\nhi")
      .expect("chunk");
    let ob_id: u64 = srv
      .commit_tx_at(tx, 100)
      .await
      .expect("commit")
      .parse()
      .expect("id");
    let ob = srv
      .plane()
      .get_outbox(tid, ob_id)
      .await
      .expect("get ob")
      .expect("ob");
    let mut sched = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: ob.shard_bucket,
      host_id: 1,
      lease_ms: 1_000,
      max_retry: 1,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched.notify_due(100);
    let tick = srv
      .tick_outbox_and_bounce(&mut sched, tid, 100)
      .await
      .expect("tick");
    let _ = sink.take();
    let done = srv
      .complete_outbox_attempt(
        &mut sched,
        &OutboxAttemptCompleteReq {
          tenant_id: tid,
          leased: &tick.claimed[0],
          outcome: AttemptOutcome::Delivered,
          smtp_code: Some(250),
          enhanced_code: None,
          diagnostic: "ok",
          err_code: 0,
          mx_host: Some("mx.outside.example"),
          src_ip: None,
          orig_headers: None,
          now_ms: 110,
        },
      )
      .await
      .expect("complete");
    assert_eq!(done.outbox.state, OUTBOX_DELIVERED);
    let deltas = sink.take();
    assert_eq!(deltas.len(), 1);
    assert_eq!(deltas[0].quota_group_id, grp.group_id);
  }));
}

#[cfg(feature = "send")]
#[test]
fn check_submit_sender_propagates_transient_kv_errors_as_451() {
  block_on(Box::pin(async {
    let kv = FaultKv::new(MemKvStore::new());
    let plane = MailPlane::new(kv.clone(), MemObjStore::new()).expect("plane");
    let tid = TenantId::new(2).expect("tid");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    let _ = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"alice-pass",
        principal_id: Some(7),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("server")
      .with_bucket_resource_id(1);
    let principal = srv
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    // Unauthorized sender on healthy KV returns 553 PermFail.
    let perm = SmtpDeliverSpi::check_submit_sender(
      &srv,
      peer_v6(),
      "c.example",
      &principal,
      "other@example.com",
    )
    .await
    .expect("healthy perm verdict");
    assert!(matches!(perm, EnvelopeVerdict::PermFail { code: 553, .. }));

    // Transient KV error during alias lookup must return Err -> 451 4.3.0, never 553 PermFail.
    kv.fail_next_begin_at(1);
    let err = SmtpDeliverSpi::check_submit_sender(
      &srv,
      peer_v6(),
      "c.example",
      &principal,
      "alias@example.com",
    )
    .await
    .expect_err("transient kv failure must propagate");
    kv.clear_fault();
    let (smtp_code, msg) = SmtpDeliverSpi::map_deliver_err(&srv, &err);
    assert_eq!(smtp_code, 451);
    assert!(msg.starts_with("4.3.0 "));
  }));
}

#[test]
fn usage_scan_and_fold_propagate_corrupt_kv_keys() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let tid = TenantId::new(11).expect("tid");
    let mut txn = kv.begin(None).await.expect("begin");
    let fence = kv.shard_fence(b"seed").expect("fence");

    // Seed one valid usage_delta row so fold probes this tenant shard.
    let row = UsageDeltaRow {
      tenant_id: tid.get(),
      subject_kind: 3,
      subject_id: tid.get(),
      engine_id: EngineId::MAIL.get(),
      hour_ts: 1,
      req_cnt: 1,
      in_byte: 42,
      ..UsageDeltaRow::default()
    };
    let valid_key = static_row_key::<UsageDeltaRow>(&USAGE_DELTA_SCHEMA, &row.key()).expect("key");
    let mut val = Vec::new();
    let aad = RowKeyAad::new(KeyspaceId::default(), &valid_key);
    let mut b = RowBuilder::new_with_aad(&mut val, aad);
    row.encode(&mut b).expect("encode");
    txn
      .put_cond(valid_key, val, WriteCond::IfAbsent)
      .expect("put valid");

    // Inject a corrupt key inside USAGE_DELTA range (unknown record kind `b'z'`).
    let (mut corrupt_key, _) =
      rel_table_range(true, &tid.get().to_be_bytes(), sys_table_id::USAGE_DELTA).expect("range");
    corrupt_key.extend_from_slice(&[b'z', 1]);
    txn
      .put_cond(corrupt_key, vec![1, 2, 3], WriteCond::IfAbsent)
      .expect("put corrupt");
    txn.commit(&[fence], None).await.expect("commit");

    let query_err = query_mail_usage_subtree(&kv, tid)
      .await
      .expect_err("corrupt key must fail query_mail_usage_subtree");
    assert!(matches!(query_err, Error::Rel(_)));

    let fold_err = fold_mail_usage_to_rollup(&kv, 10)
      .await
      .expect_err("corrupt key must fail fold_mail_usage_to_rollup");
    assert!(matches!(fold_err, Error::Rel(_)));
  }));
}

#[test]
fn cert_cdc_propagates_corrupt_relational_key() {
  let store = MailCertStore::empty();
  let keyring = DkimKeyring::with_key(1, [0x11_u8; 32]);

  // Truncated R03 key starting with `b't'` must surface RelErr rather than `Ok(None)`.
  let bad_ev = CdcEvent {
    start_ts: HlcTs::new(10, 0),
    commit_ts: HlcTs::new(11, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key: vec![b't', 0, 1],
    val: Some(vec![1, 2, 3]),
  };
  let err = store
    .apply_cdc_event(&keyring, &bad_ev, 100)
    .expect_err("corrupt R03 key must fail closed");
  assert!(matches!(err, Error::Rel(_)));

  // Foreign non-R03 auxiliary key returns Ok(None).
  let foreign_ev = CdcEvent {
    start_ts: HlcTs::new(12, 0),
    commit_ts: HlcTs::new(13, 0),
    seq: 1,
    txn_source: 0,
    op: CdcOp::Put,
    key: vec![b'q', 1, 2, 3],
    val: Some(vec![1]),
  };
  assert_eq!(
    store
      .apply_cdc_event(&keyring, &foreign_ev, 100)
      .expect("foreign key ignored"),
    None
  );
}

#[cfg(feature = "send")]
#[test]
fn dispatch_fails_closed_on_corrupt_outbox_raw_blob_ref() {
  block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let plane = MailPlane::new(kv, MemObjStore::new()).expect("plane");
    let tid = TenantId::new(2).expect("tid");
    let pool = plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
      .await
      .expect("pool");
    let (dom, _) = plane
      .create_domain(tid, "example.com", 1, pool.pool_id, 1)
      .await
      .expect("domain");
    plane
      .verify_domain(tid, dom.domain_id, 2)
      .await
      .expect("verify");
    let _ = plane
      .create_account(&CreateAccountReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        local_part: "alice",
        password: b"alice-pass",
        principal_id: Some(7),
        storage_quota_byte: 1024 * 1024,
        now_ms: 3,
      })
      .await
      .expect("account");
    let sink = RecordingSink::default();
    let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("server")
      .with_usage_sink(sink.clone())
      .with_bucket_resource_id(1);
    let principal = srv
      .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
      .await
      .expect("auth")
      .expect("principal");

    let srv_ref = &srv;
    let submit_corrupt = |at_ms: u64, subject: &str, rcpt: &str| {
      let mut tx = srv_ref.begin_submit_tx(SubmitTxReq {
        peer: peer_v6(),
        helo: "c.example",
        sender: "alice@example.com",
        rcpt_li: vec![rcpt.to_owned()],
        principal: principal.clone(),
        tls_used: true,
      });
      let body = format!("From: alice@example.com\r\nSubject: {subject}\r\n\r\nhi");
      srv_ref
        .append_chunk(&mut tx, body.as_bytes())
        .expect("chunk");
      async move {
        let ob_id: u64 = srv_ref
          .commit_tx_at(tx, at_ms)
          .await
          .expect("commit")
          .parse()
          .expect("id");
        let mut corrupt_ob = srv_ref
          .plane()
          .get_outbox(tid, ob_id)
          .await
          .expect("get")
          .expect("ob");
        corrupt_ob.raw_blob_raw = vec![0xff, 0xff, 0xff];
        srv_ref
          .plane()
          .put_outbox(tid, &corrupt_ob)
          .await
          .expect("put corrupt");
        (ob_id, corrupt_ob)
      }
    };

    // 1. `complete_outbox_attempt(Delivered)` rejects corrupt `raw_blob_raw` instead of metering 0 bytes.
    let (_ob_id1, corrupt_ob1) = submit_corrupt(200, "blob1", "dest1@outside.example").await;
    let mut sched1 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: corrupt_ob1.shard_bucket,
      host_id: 1,
      lease_ms: 1_000,
      max_retry: 2,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched1.notify_due(200);
    let tick1 = srv
      .tick_outbox_and_bounce(&mut sched1, tid, 200)
      .await
      .expect("tick1");
    let _ = sink.take();
    let err1 = srv
      .complete_outbox_attempt(
        &mut sched1,
        &OutboxAttemptCompleteReq {
          tenant_id: tid,
          leased: &tick1.claimed[0],
          outcome: AttemptOutcome::Delivered,
          smtp_code: Some(250),
          enhanced_code: None,
          diagnostic: "ok",
          err_code: 0,
          mx_host: Some("mx.outside.example"),
          src_ip: None,
          orig_headers: None,
          now_ms: 210,
        },
      )
      .await
      .expect_err("corrupt blob ref must fail Delivered completion");
    assert!(matches!(err1, Error::Mail(MailCoreErr::InvalidRow(_))));
    assert!(sink.take().is_empty());

    // 2. `complete_outbox_send_results` (terminal PermFail -> OUTBOX_FAILED) rejects corrupt `raw_blob_raw`.
    let (_ob_id2, corrupt_ob2) = submit_corrupt(300, "blob2", "dest2@outside.example").await;
    let mut sched2 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: corrupt_ob2.shard_bucket,
      host_id: 2,
      lease_ms: 1_000,
      max_retry: 2,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched2.notify_due(300);
    let tick2 = srv
      .tick_outbox_and_bounce(&mut sched2, tid, 300)
      .await
      .expect("tick2");
    let _ = sink.take();
    let err2 = srv
      .complete_outbox_send_results(
        &mut sched2,
        &OutboxSendResultsReq {
          tenant_id: tid,
          leased: &tick2.claimed[0],
          results: &[RcptSendResult {
            rcpt: "dest2@outside.example".to_owned(),
            outcome: SendOutcome::PermFail {
              mx_host: "mx.outside.example".to_owned(),
              src_ip: None,
              code: 550,
              msg: "5.1.1 user unknown".to_owned(),
            },
          }],
          orig_headers: Some(b"From: alice@example.com\r\n"),
          now_ms: 310,
        },
      )
      .await
      .expect_err("corrupt blob ref must fail PermFail send results");
    assert!(matches!(err2, Error::Mail(MailCoreErr::InvalidRow(_))));
    assert!(sink.take().is_empty());

    // 3. `tick_outbox_and_bounce` dead-lettering exhausted outbox rejects corrupt `raw_blob_raw`.
    let (ob_id3, corrupt_ob3) = submit_corrupt(400, "blob3", "dest3@outside.example").await;
    let mut sched3 = MailOutboxScheduler::new(SchedulerCfg {
      shard_bucket: corrupt_ob3.shard_bucket,
      host_id: 3,
      lease_ms: 50,
      max_retry: 1,
      base_backoff_ms: 10,
      max_backoff_ms: 50,
    });
    sched3.notify_due(400);
    let tick3 = srv
      .tick_outbox_and_bounce(&mut sched3, tid, 400)
      .await
      .expect("claim before lease expiry");
    assert_eq!(tick3.claimed.len(), 1);
    let _ = sink.take();
    sched3.notify_due(450);
    let err3 = srv
      .tick_outbox_and_bounce(&mut sched3, tid, 450)
      .await
      .expect_err("corrupt blob ref must fail dead-letter metering");
    assert!(matches!(err3, Error::Mail(MailCoreErr::InvalidRow(_))));
    assert!(sink.take().is_empty());
    let final_ob = srv
      .plane()
      .get_outbox(tid, ob_id3)
      .await
      .expect("get final")
      .expect("final ob");
    assert_eq!(final_ob.state, OUTBOX_FAILED);
  }));
}

#[cfg(feature = "send")]
#[test]
fn helo_for_source_fails_closed_on_invalid_sender_domain() {
  let v6_ip = IpAddr::V6(Ipv6Addr::new(
    0x2001, 0x0db8, 0, 1, 0x1122, 0x3344, 0x5566, 0x7788,
  ));
  let v4_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10));

  assert!(try_helo_for_source(v6_ip, "", "fallback.example").is_err());
  assert!(try_helo_for_source(v6_ip, "bad domain!", "fallback.example").is_err());
  assert_eq!(
    helo_for_source(v6_ip, "bad domain!", "fallback.example"),
    ""
  );

  let ok_v6 = try_helo_for_source(v6_ip, "example.com", "fallback.example").expect("valid v6");
  assert!(ok_v6.starts_with("v6-"));
  assert!(ok_v6.ends_with(".mail.v6.example.com"));

  assert_eq!(
    try_helo_for_source(v4_ip, "", "mx.fallback.example").expect("valid v4"),
    "mx.fallback.example"
  );
  assert!(try_helo_for_source(v4_ip, "example.com", "   ").is_err());

  block_on(Box::pin(async {
    let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
    let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
      .expect("server");
    assert!(
      SmtpOutboundSpi::helo_host(&srv, v6_ip, "bad domain!")
        .await
        .is_err()
    );
  }));
}
