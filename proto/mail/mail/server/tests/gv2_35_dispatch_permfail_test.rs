//! Regression tests for `GV2_35`: independent per-recipient `PermFailItem` bounce
//! classification, suppression, forwarding destination circuit-breaking, and exact
//! `OutboundBounce` usage metering across mixed `550 5.7.1` / `550 5.1.1` outcomes.

#![cfg(feature = "send")]

use core::{
  future::Future,
  hint::spin_loop,
  mem,
  net::{IpAddr, Ipv6Addr},
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, net::SocketAddr, rc::Rc};

use anydb_mail_core::{
  CreateAccountReq, FWD_DEST_BOUNCED, FWD_REVOKE_HARD_BOUNCE, MESSAGE_BOUNCED, MESSAGE_QUEUED,
  MailPlane, OUTBOX_DELIVERED, OUTBOX_FAILED, OUTBOX_PENDING,
};
use anydb_mail_route::{BounceClass, LeasedOutbox, MailOutboxScheduler, SchedulerCfg};
use anydb_mail_server::{
  Error, LocalAuthVerifier, MailPrincipal, MailServer, MailServerConfig, MailUsageDelta,
  MailUsagePoint, MailUsageSink, OutboxSendResultsReq, Result as MailResult, SubmitTxReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;
use hio_smtp::{FailStage, RcptSendResult, SendOutcome};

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

fn run_async<F: Future<Output = MailResult<()>>>(fut: F) -> MailResult<()> {
  block_on(fut)
}

fn peer_v6() -> SocketAddr {
  SocketAddr::new(
    IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 0x42)),
    2525,
  )
}

#[derive(Clone, Default)]
struct RecordingSink {
  deltas: Rc<RefCell<Vec<MailUsageDelta>>>,
}

impl RecordingSink {
  fn take(&self) -> Vec<MailUsageDelta> {
    let mut guard = self.deltas.borrow_mut();
    mem::take(&mut *guard)
  }

  fn bounce_msg_cnt(&self) -> u64 {
    self
      .deltas
      .borrow()
      .iter()
      .filter(|delta| delta.point == MailUsagePoint::OutboundBounce)
      .map(|delta| delta.msg_cnt)
      .sum()
  }
}

impl MailUsageSink for RecordingSink {
  fn record(&self, delta: MailUsageDelta) {
    self.deltas.borrow_mut().push(delta);
  }
}

struct TestEnv {
  tenant_id: TenantId,
  account_id: u64,
  server: MailServer<MemKvStore, MemObjStore, TestNoopEmitter, LocalAuthVerifier, RecordingSink>,
  sink: RecordingSink,
  principal: MailPrincipal,
}

async fn setup_env() -> MailResult<TestEnv> {
  let kv = MemKvStore::new();
  let obj = MemObjStore::new();
  let plane = MailPlane::new(kv, obj)?;
  let tenant_id = TenantId::new(2).ok_or(Error::Config("invalid tenant id"))?;
  let pool = plane
    .create_ip_pool(TenantId::ROOT, "default", true, true, 1)
    .await?;
  let (domain, _) = plane
    .create_domain(tenant_id, "example.com", 1, pool.pool_id, 1)
    .await?;
  plane.verify_domain(tenant_id, domain.domain_id, 2).await?;
  let account = plane
    .create_account(&CreateAccountReq {
      tenant_id,
      domain_id: domain.domain_id,
      local_part: "alice",
      password: b"alice-pass",
      principal_id: Some(10),
      storage_quota_byte: 4 * 1024 * 1024,
      now_ms: 3,
    })
    .await?;

  let sink = RecordingSink::default();
  let server = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)?
    .with_bucket_resource_id(1)
    .with_usage_sink(sink.clone());
  let principal = server
    .authenticate("mail.example.com", "alice@example.com", b"alice-pass")
    .await?
    .ok_or(Error::Config("missing alice principal"))?;

  Ok(TestEnv {
    tenant_id,
    account_id: account.account_id,
    server,
    sink,
    principal,
  })
}

async fn submit_and_lease(
  env: &TestEnv,
  rcpt_li: Vec<String>,
  now_ms: u64,
) -> MailResult<(MailOutboxScheduler, LeasedOutbox, u64)> {
  let mut tx = env.server.begin_submit_tx(SubmitTxReq {
    peer: peer_v6(),
    helo: "client.example",
    sender: "alice@example.com",
    rcpt_li,
    principal: env.principal.clone(),
    tls_used: true,
  });
  env.server.append_chunk(
    &mut tx,
    b"From: Alice <alice@example.com>\r\nSubject: gv2-35\r\n\r\nhello",
  )?;
  let outbox_id = env
    .server
    .commit_tx_at(tx, now_ms)
    .await?
    .parse::<u64>()
    .map_err(|_| Error::Config("invalid outbox id"))?;
  let ob = env
    .server
    .plane()
    .get_outbox(env.tenant_id, outbox_id)
    .await?
    .ok_or(Error::Config("missing outbox record"))?;
  let mut sched = MailOutboxScheduler::new(SchedulerCfg {
    shard_bucket: ob.shard_bucket,
    host_id: 1,
    lease_ms: 500,
    max_retry: 2,
    base_backoff_ms: 10,
    max_backoff_ms: 50,
  });
  sched.notify_due(now_ms);
  let tick = env
    .server
    .tick_outbox_and_bounce(&mut sched, env.tenant_id, now_ms)
    .await?;
  let leased = tick
    .claimed
    .into_iter()
    .next()
    .ok_or(Error::Config("expected one leased outbox"))?;
  let msg_id = ob.message_id;
  Ok((sched, leased, msg_id))
}

fn perm_result(rcpt: &str, code: u16, msg: &str) -> RcptSendResult {
  RcptSendResult {
    rcpt: rcpt.to_owned(),
    outcome: SendOutcome::PermFail {
      mx_host: "mx.remote.example".to_owned(),
      src_ip: None,
      code,
      msg: msg.to_owned(),
    },
  }
}

fn ok_result(rcpt: &str) -> RcptSendResult {
  RcptSendResult {
    rcpt: rcpt.to_owned(),
    outcome: SendOutcome::Delivered {
      mx_host: "mx.remote.example".to_owned(),
      src_ip: None,
      code: 250,
      msg: "2.0.0 Ok".to_owned(),
    },
  }
}

fn temp_result(rcpt: &str) -> RcptSendResult {
  RcptSendResult {
    rcpt: rcpt.to_owned(),
    outcome: SendOutcome::TempFail {
      mx_host: "mx.remote.example".to_owned(),
      src_ip: None,
      code: 451,
      msg: "4.7.1 Try again later".to_owned(),
      stage: FailStage::RcptTo,
    },
  }
}

#[test]
fn gv2_35_partial_mixed_permfail_both_orders_suppress_only_511_and_meter_exact() -> MailResult<()> {
  run_async(async {
    let env = setup_env().await?;
    env
      .server
      .plane()
      .allow_forward_dest(env.tenant_id, "policy-a@remote.example", false, 10)
      .await?;
    env
      .server
      .plane()
      .allow_forward_dest(env.tenant_id, "nouser-a@remote.example", false, 11)
      .await?;
    env
      .server
      .plane()
      .allow_forward_dest(env.tenant_id, "ok-a@remote.example", false, 12)
      .await?;

    // Order 1: 250 Delivered + 550 5.7.1 Policy rejected + 550 5.1.1 User unknown.
    let (mut sched_a, leased_a, msg_a) = submit_and_lease(
      &env,
      vec![
        "ok-a@remote.example".to_owned(),
        "policy-a@remote.example".to_owned(),
        "nouser-a@remote.example".to_owned(),
      ],
      10_000,
    )
    .await?;
    let _ = env.sink.take();

    let out_a = env
      .server
      .complete_outbox_send_results(
        &mut sched_a,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_a,
          results: &[
            ok_result("ok-a@remote.example"),
            perm_result("policy-a@remote.example", 550, "5.7.1 Policy rejected"),
            perm_result("nouser-a@remote.example", 550, "5.1.1 User unknown"),
          ],
          orig_headers: None,
          now_ms: 10_010,
        },
      )
      .await?;

    assert_eq!(out_a.outbox.state, OUTBOX_DELIVERED);
    assert_eq!(
      out_a
        .dsn
        .as_ref()
        .ok_or(Error::Config("expected partial dsn"))?
        .suppressed_cnt,
      1
    );
    assert!(
      env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "nouser-a@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "policy-a@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "ok-a@remote.example")
        .await?
    );
    // Both 550 PermanentBounce recipients independently trip forward circuit-breaker; 250 stays valid.
    let policy_fwd = env
      .server
      .plane()
      .get_forward_dest(env.tenant_id, "policy-a@remote.example")
      .await?
      .ok_or(Error::Config("missing policy fwd dest"))?;
    let nouser_fwd = env
      .server
      .plane()
      .get_forward_dest(env.tenant_id, "nouser-a@remote.example")
      .await?
      .ok_or(Error::Config("missing nouser fwd dest"))?;
    assert_eq!(policy_fwd.verify_state, FWD_DEST_BOUNCED);
    assert_eq!(policy_fwd.revoked_reason, FWD_REVOKE_HARD_BOUNCE);
    assert_eq!(nouser_fwd.verify_state, FWD_DEST_BOUNCED);
    assert_eq!(nouser_fwd.revoked_reason, FWD_REVOKE_HARD_BOUNCE);
    assert!(
      env
        .server
        .plane()
        .is_forward_dest_allowed(env.tenant_id, "ok-a@remote.example")
        .await?
    );
    assert_eq!(env.sink.bounce_msg_cnt(), 2);
    let msg_row_a = env
      .server
      .plane()
      .get_message(env.tenant_id, env.account_id, msg_a)
      .await?
      .ok_or(Error::Config("missing msg_a"))?;
    assert_eq!(msg_row_a.state, MESSAGE_QUEUED);

    // Order 2 (reverse): 451 TempFail + 550 5.1.1 FIRST + 550 5.7.1 SECOND.
    let (mut sched_b, leased_b, msg_b) = submit_and_lease(
      &env,
      vec![
        "retry-b@remote.example".to_owned(),
        "nouser-b@remote.example".to_owned(),
        "policy-b@remote.example".to_owned(),
      ],
      11_000,
    )
    .await?;
    let _ = env.sink.take();

    let out_b = env
      .server
      .complete_outbox_send_results(
        &mut sched_b,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_b,
          results: &[
            temp_result("retry-b@remote.example"),
            perm_result("nouser-b@remote.example", 550, "5.1.1 User unknown"),
            perm_result("policy-b@remote.example", 550, "5.7.1 Policy rejected"),
          ],
          orig_headers: None,
          now_ms: 11_010,
        },
      )
      .await?;

    assert_eq!(out_b.outbox.state, OUTBOX_PENDING);
    let dsn_b = out_b.dsn.ok_or(Error::Config("expected partial dsn_b"))?;
    assert_eq!(dsn_b.suppressed_cnt, 1);
    assert_eq!(dsn_b.bounce_class, BounceClass::InvalidRecipient);
    assert!(
      env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "nouser-b@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "policy-b@remote.example")
        .await?
    );
    assert_eq!(env.sink.bounce_msg_cnt(), 2);
    let msg_row_b = env
      .server
      .plane()
      .get_message(env.tenant_id, env.account_id, msg_b)
      .await?
      .ok_or(Error::Config("missing msg_b"))?;
    assert_eq!(msg_row_b.state, MESSAGE_QUEUED);

    Ok(())
  })
}

#[test]
fn gv2_35_all_permfail_mixed_571_and_511_both_orders_independent() -> MailResult<()> {
  run_async(async {
    let env = setup_env().await?;
    env
      .server
      .plane()
      .allow_forward_dest(env.tenant_id, "policy-all-1@remote.example", false, 20)
      .await?;
    env
      .server
      .plane()
      .allow_forward_dest(env.tenant_id, "gone-all-1@remote.example", false, 21)
      .await?;

    // Order 1: 550 5.7.1 first, 550 5.1.1 second (all permanent failures).
    let (mut sched_1, leased_1, msg_1) = submit_and_lease(
      &env,
      vec![
        "policy-all-1@remote.example".to_owned(),
        "gone-all-1@remote.example".to_owned(),
      ],
      20_000,
    )
    .await?;
    let _ = env.sink.take();

    let out_1 = env
      .server
      .complete_outbox_send_results(
        &mut sched_1,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_1,
          results: &[
            perm_result("policy-all-1@remote.example", 550, "5.7.1 Policy rejected"),
            perm_result("gone-all-1@remote.example", 550, "5.1.1 User unknown"),
          ],
          orig_headers: None,
          now_ms: 20_010,
        },
      )
      .await?;

    assert_eq!(out_1.outbox.state, OUTBOX_FAILED);
    let dsn_1 = out_1.dsn.ok_or(Error::Config("expected dsn_1"))?;
    assert_eq!(dsn_1.suppressed_cnt, 1);
    assert_eq!(dsn_1.bounce_class, BounceClass::InvalidRecipient);
    assert!(
      env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "gone-all-1@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "policy-all-1@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_forward_dest_allowed(env.tenant_id, "policy-all-1@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_forward_dest_allowed(env.tenant_id, "gone-all-1@remote.example")
        .await?
    );
    assert_eq!(env.sink.bounce_msg_cnt(), 2);
    let msg_row_1 = env
      .server
      .plane()
      .get_message(env.tenant_id, env.account_id, msg_1)
      .await?
      .ok_or(Error::Config("missing msg_1"))?;
    assert_eq!(msg_row_1.state, MESSAGE_BOUNCED);

    // Order 2 (reverse): 550 5.1.1 first, 550 5.7.1 second (all permanent failures).
    let (mut sched_2, leased_2, msg_2) = submit_and_lease(
      &env,
      vec![
        "gone-all-2@remote.example".to_owned(),
        "policy-all-2@remote.example".to_owned(),
      ],
      21_000,
    )
    .await?;
    let _ = env.sink.take();

    let out_2 = env
      .server
      .complete_outbox_send_results(
        &mut sched_2,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_2,
          results: &[
            perm_result("gone-all-2@remote.example", 550, "5.1.1 User unknown"),
            perm_result("policy-all-2@remote.example", 550, "5.7.1 Policy rejected"),
          ],
          orig_headers: None,
          now_ms: 21_010,
        },
      )
      .await?;

    assert_eq!(out_2.outbox.state, OUTBOX_FAILED);
    let dsn_2 = out_2.dsn.ok_or(Error::Config("expected dsn_2"))?;
    assert_eq!(dsn_2.suppressed_cnt, 1);
    assert!(
      env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "gone-all-2@remote.example")
        .await?
    );
    assert!(
      !env
        .server
        .plane()
        .is_recipient_suppressed(env.tenant_id, env.account_id, "policy-all-2@remote.example")
        .await?
    );
    assert_eq!(env.sink.bounce_msg_cnt(), 2);
    let msg_row_2 = env
      .server
      .plane()
      .get_message(env.tenant_id, env.account_id, msg_2)
      .await?
      .ok_or(Error::Config("missing msg_2"))?;
    assert_eq!(msg_row_2.state, MESSAGE_BOUNCED);

    Ok(())
  })
}

#[test]
fn gv2_35_empty_and_uniform_permfail_boundaries() -> MailResult<()> {
  run_async(async {
    let env = setup_env().await?;

    // Empty results slice fails without emitting bounce usage.
    let (mut sched_e, leased_e, _) =
      submit_and_lease(&env, vec!["one@remote.example".to_owned()], 30_000).await?;
    let _ = env.sink.take();
    let err_res = env
      .server
      .complete_outbox_send_results(
        &mut sched_e,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_e,
          results: &[],
          orig_headers: None,
          now_ms: 30_005,
        },
      )
      .await;
    assert!(matches!(err_res, Err(Error::Config(_))));
    assert_eq!(env.sink.bounce_msg_cnt(), 0);

    // Uniform 550 5.1.1 across 3 recipients suppresses all 3 and records 3 bounces.
    let (mut sched_u, leased_u, _) = submit_and_lease(
      &env,
      vec![
        "u1@remote.example".to_owned(),
        "u2@remote.example".to_owned(),
        "u3@remote.example".to_owned(),
      ],
      31_000,
    )
    .await?;
    let _ = env.sink.take();
    let out_u = env
      .server
      .complete_outbox_send_results(
        &mut sched_u,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_u,
          results: &[
            perm_result("u1@remote.example", 550, "5.1.1 User unknown"),
            perm_result("u2@remote.example", 550, "5.1.1 User unknown"),
            perm_result("u3@remote.example", 550, "5.1.1 User unknown"),
          ],
          orig_headers: None,
          now_ms: 31_010,
        },
      )
      .await?;
    assert_eq!(out_u.outbox.state, OUTBOX_FAILED);
    assert_eq!(
      out_u
        .dsn
        .as_ref()
        .ok_or(Error::Config("expected dsn_u"))?
        .suppressed_cnt,
      3
    );
    for addr in [
      "u1@remote.example",
      "u2@remote.example",
      "u3@remote.example",
    ] {
      assert!(
        env
          .server
          .plane()
          .is_recipient_suppressed(env.tenant_id, env.account_id, addr)
          .await?
      );
    }
    assert_eq!(env.sink.bounce_msg_cnt(), 3);

    // Uniform 550 5.7.1 across 2 recipients suppresses 0 and records 2 bounces.
    let (mut sched_p, leased_p, _) = submit_and_lease(
      &env,
      vec![
        "p1@remote.example".to_owned(),
        "p2@remote.example".to_owned(),
      ],
      32_000,
    )
    .await?;
    let _ = env.sink.take();
    let out_p = env
      .server
      .complete_outbox_send_results(
        &mut sched_p,
        &OutboxSendResultsReq {
          tenant_id: env.tenant_id,
          leased: &leased_p,
          results: &[
            perm_result("p1@remote.example", 550, "5.7.1 Policy rejected"),
            perm_result("p2@remote.example", 550, "5.7.1 Policy rejected"),
          ],
          orig_headers: None,
          now_ms: 32_010,
        },
      )
      .await?;
    assert_eq!(out_p.outbox.state, OUTBOX_FAILED);
    assert_eq!(
      out_p
        .dsn
        .as_ref()
        .ok_or(Error::Config("expected dsn_p"))?
        .suppressed_cnt,
      0
    );
    for addr in ["p1@remote.example", "p2@remote.example"] {
      assert!(
        !env
          .server
          .plane()
          .is_recipient_suppressed(env.tenant_id, env.account_id, addr)
          .await?
      );
    }
    assert_eq!(env.sink.bounce_msg_cnt(), 2);

    Ok(())
  })
}
