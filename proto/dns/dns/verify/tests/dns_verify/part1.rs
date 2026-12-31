use core::pin::pin;

use super::*;

#[test]
fn config_parse_and_defaults() {
  let cfg = parse_verify_config(
    "verified_recheck_ms: 1000\ndegraded_recheck_ms: 500\ngrace_ms: 100\nmax_fail_cnt: 2\nretry_backoff_ms:\n  - 10\n  - 20\n  - 30\nnode_host_li:\n  - 7\nnode_sample_cnt: 2\n",
  )
  .expect("parse");
  assert_eq!(cfg.verified_recheck_ms, 1000);
  assert_eq!(cfg.retry_backoff_ms, [10, 20, 30]);
  assert_eq!(cfg.max_fail_cnt, 2);
  assert_eq!(cfg.node_host_li, vec![7]);
  assert_eq!(cfg.node_sample_cnt, 2);
  assert!(matches!(
    parse_verify_config("max_fail_cnt: 0\n"),
    Err(Error::Config(_))
  ));
}

#[test]
fn ownership_cas_degraded_grace_suspend_and_recover_events() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let emitter = RecordingEmitter::default();
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 3,
      degraded_recheck_ms: 500,
      verified_recheck_ms: 6000,
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(report.check.recv_gate_ok);
    assert_eq!(report.check.send_verify_state, VERIFY_VERIFIED);
    assert!(report.check.send_gate_ok);
    assert!(report.check.ownership_ok);
    assert!(report.check.dkim_s1_ok);
    assert!(report.check.spf_ok);
    assert!(report.check.dmarc_ok);
    assert!(report.check.mx_ok);
    assert!(report.check.rp_ok);
    assert_eq!(report.check.next_check_ms, 6100);
    assert!(report.event_kind.is_none());

    let check_txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin global check");
    let global = GlobalNameRow::get(
      &check_txn,
      &GlobalNameRowKey {
        kind: 1,
        engine_id: EngineId::MAIL.get(),
        name: "example.com".to_owned(),
      },
    )
    .await
    .expect("global")
    .expect("global exists");
    register_global_name_only(&global);
    assert_eq!(global.tenant_id, fx.tenant_id.get());
    assert_eq!(global.subject_id, fx.domain_id);
    assert_eq!(fx.token_hex.len(), 32);

    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    let degraded = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("degraded");
    assert_eq!(degraded.check.send_verify_state, VERIFY_DEGRADED);
    assert!(degraded.check.send_gate_ok);
    assert_eq!(degraded.check.send_grace_until_ms, 1200);
    assert_eq!(degraded.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(degraded.check.recv_gate_ok);
    assert_eq!(degraded.check.last_check_code & DIAG_DKIM, DIAG_DKIM);
    assert_eq!(degraded.event_kind, Some("dns_degraded"));

    let still_grace = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 900,
      },
    )
    .await
    .expect("grace");
    assert_eq!(still_grace.check.send_verify_state, VERIFY_DEGRADED);
    assert!(still_grace.check.send_gate_ok);
    assert_eq!(still_grace.check.send_fail_cnt, 2);

    let suspended = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("suspend");
    assert_eq!(suspended.check.send_verify_state, VERIFY_SUSPENDED);
    assert!(!suspended.check.send_gate_ok);
    assert_eq!(suspended.check.send_fail_cnt, 3);
    assert_eq!(suspended.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(suspended.check.recv_gate_ok);
    assert_eq!(suspended.event_kind, Some("send_suspended"));

    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    let recovered = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect("recover");
    assert_eq!(recovered.check.send_verify_state, VERIFY_VERIFIED);
    assert!(recovered.check.send_gate_ok);
    assert_eq!(recovered.check.send_fail_cnt, 0);
    assert_eq!(recovered.event_kind, Some("dns_recovered"));
    let path_li = emitter.path_li.borrow().clone();
    assert_eq!(
      path_li,
      vec![
        "sys/mail/example.com".to_owned(),
        "sys/mail/example.com".to_owned(),
        "sys/mail/example.com".to_owned(),
      ]
    );
    let raw_event = fx
      .rel
      .kv()
      .get(b"verify/event/3", None, None)
      .await
      .expect("event")
      .expect("recovered event persisted");
    let event_json = String::from_utf8(raw_event).expect("utf8 event");
    assert!(event_json.contains("\"event_kind\":\"dns_recovered\""));
    assert!(event_json.contains("\"domain_norm\":\"example.com\""));
  }));
}

#[test]
fn if173_same_txn_atomicity_exact_rule_and_no_transition_delta() {
  block_on(Box::pin(async {
    // 1. Exact rule matching (same-kind hits 1, other-kind hits 0, no `#` in source_path, 0 delta when unchanged).
    let fx = fixture().await;
    let emitter = exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_degraded");
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 3,
      degraded_recheck_ms: 500,
      verified_recheck_ms: 6000,
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };

    // Initial verify: Pending -> Verified (event_kind = None -> 0 events).
    let initial = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("initial verify");
    assert_eq!(initial.check.send_verify_state, VERIFY_VERIFIED);
    assert!(initial.event_kind.is_none());
    assert_eq!(emitter.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Recheck while still Verified: no transition -> event delta is 0.
    let steady = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 150,
      },
    )
    .await
    .expect("steady verify");
    assert_eq!(steady.check.send_verify_state, VERIFY_VERIFIED);
    assert!(steady.event_kind.is_none());
    assert_eq!(emitter.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // 2. Event staging failure rolls back both state change and event write (all-or-nothing).
    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    emitter.set_fail_next_cnt(1);
    let stage_err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect_err("staging failure must abort txn");
    assert!(stage_err.to_string().contains("injected stage failure"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_VERIFIED)
    );
    assert_eq!(emitter.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // 3a. Pre-commit cancellation (future dropped before commit) rolls back both state and event.
    fx.lookup.park_mx.set(true);
    {
      let mut fut = pin!(verify_domain(
        &fx.rel,
        &fx.cols,
        &fx.lookup,
        &emitter,
        &cfg,
        VerifyReq {
          tenant_id: fx.tenant_id,
          domain_id: fx.domain_id,
          now_ms: 210,
        },
      ));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
      assert!(fx.lookup.parked.get());
    }
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_VERIFIED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // 3b. Pre-commit epoch fence right after event staging aborts the shared commit:
    // neither state transition nor outbox row is persisted.
    let fence_emitter = EpochBumpEmitter {
      inner: exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_degraded"),
      kv: fx.kv.clone(),
      bump_to: Cell::new(Some(2)),
    };
    let abort_err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &fence_emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 220,
      },
    )
    .await
    .expect_err("pre-commit epoch fence must abort shared txn");
    assert!(abort_err.to_string().contains("stale epoch"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_VERIFIED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // 4. Commit succeeds and reply is dropped (simulated lost ack): reopening KvRelEngine
    // observes BOTH state transition (VERIFY_DEGRADED) AND matching event in the store.
    emitter.clear();
    let _lost_ack = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 230,
      },
    )
    .await
    .expect("commit succeeds even if caller drops reply");

    let reopened = KvRelEngine::new(fx.kv.clone());
    register_test_mail_schemas(&reopened);
    let _reopened_cols = MailVerifyCols::from_catalog(&reopened).expect("reopened cols");
    assert_eq!(
      read_persisted_state(&reopened, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_DEGRADED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);
    let env_li = emitter.envelope_li();
    assert_eq!(env_li.len(), 1);
    assert_eq!(env_li[0].source_path, "sys/mail/example.com");
    assert!(!env_li[0].source_path.contains('#'));
    assert_eq!(env_li[0].event_kind, "dns_degraded");

    // Grace-window failure (Degraded -> Degraded, no transition): 0 new events.
    let grace_rep = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 900,
      },
    )
    .await
    .expect("grace");
    assert_eq!(grace_rep.check.send_verify_state, VERIFY_DEGRADED);
    assert!(grace_rep.event_kind.is_none());
    assert_eq!(emitter.envelope_li().len(), 1);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);

    // Other-kind transition (send_suspended) does not match `#dns_degraded`: 0 new events.
    let suspend_rep = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("suspend");
    assert_eq!(suspend_rep.check.send_verify_state, VERIFY_SUSPENDED);
    assert_eq!(suspend_rep.event_kind, Some("send_suspended"));
    assert_eq!(emitter.envelope_li().len(), 1);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);

    // Other-kind transition (dns_recovered) does not match `#dns_degraded`: 0 new events.
    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    let recover_rep = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect("recover");
    assert_eq!(recover_rep.check.send_verify_state, VERIFY_VERIFIED);
    assert_eq!(recover_rep.event_kind, Some("dns_recovered"));
    assert_eq!(emitter.envelope_li().len(), 1);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);
  }));
}

#[test]
fn spf_lookup_depth_over_ten_is_rejected() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    fx.lookup.set_txt(
      "_spf.example.com",
      &["v=spf1 include:_spf0.example.com -all"],
    );
    for index in 0..11 {
      let value = format!("v=spf1 include:_spf{}.example.com -all", index + 1);
      fx.lookup
        .set_txt(&format!("_spf{index}.example.com"), &[&value]);
    }
    fx.lookup.set_txt("_spf11.example.com", &["v=spf1 -all"]);
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(fx.keyring.clone()),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.send_verify_state, VERIFY_PENDING);
    assert_eq!(report.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(report.check.recv_gate_ok);
    assert_eq!(report.check.last_check_code & DIAG_SPF, DIAG_SPF);
    assert!(report.check.spf_lookup_cnt >= 10);
    assert!(!report.check.send_gate_ok);
    assert_eq!(
      report.check.next_check_ms,
      100 + VerifyConfig::default().retry_backoff_ms[0]
    );
  }));
}
