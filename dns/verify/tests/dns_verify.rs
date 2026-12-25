//! Integration tests for the domain verification and IPv6 patrol service.

mod common;

use core::{
  cell::Cell,
  task::{Context, Poll, Waker},
};

use anydb_dns_verify::{
  DIAG_DKIM, DIAG_DMARC, DIAG_SPF, DkimKeyring, Error, MailVerifyCols, NoopVerifyEmitter,
  VERIFY_DEGRADED, VERIFY_PENDING, VERIFY_SUSPENDED, VERIFY_VERIFIED, VerifyConfig,
  VerifyDomainCheck, VerifyReq, parse_verify_config, patrol_nodes, verify_domain,
};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_proto::{MockEventEmit, MockTriggerRule};
use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{KeyRange, KvStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, EngineId, SchemaId, TenantId};
use anydb_store::KvRelEngine;
use common::{
  EpochBumpEmitter, RecordingEmitter, TestDomainCheckRow, TestDomainCheckRowKey, TestHostHealthRow,
  TestHostHealthRowKey, TestHostIpRow, block_on, fixture, register_test_mail_schemas,
};
use v6pool::Prefix64;

fn register_global_name_only(_: &GlobalNameRow) {}

async fn read_persisted_state(
  rel: &KvRelEngine<MemKvStore>,
  tenant_id: TenantId,
  domain_id: u64,
) -> Option<u8> {
  let txn = rel
    .begin(
      tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestDomainCheckRow::TABLE,
    )
    .await
    .expect("begin read check");
  let row = TestDomainCheckRow::get(
    &txn,
    &TestDomainCheckRowKey {
      tenant_id: tenant_id.get(),
      domain_id,
    },
  )
  .await
  .expect("read check");
  row.map(|r| r.verify_state)
}

async fn count_persisted_outbox_keys(kv: &MemKvStore) -> usize {
  kv.scan(&KeyRange::forward(vec![b'o'], vec![b'p'], 128), None, None)
    .await
    .expect("scan outbox keys")
    .len()
}

fn exact_degraded_emitter(tenant_id: TenantId, prefix: &'static str) -> MockEventEmit {
  let mut emitter = MockEventEmit::new();
  emitter.add_rule(
    tenant_id,
    EngineId::MAIL,
    false,
    MockTriggerRule::new(tenant_id, 2).with_source_prefix(prefix),
  );
  emitter
}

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
  block_on(async {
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
    assert_eq!(report.check.verify_state, VERIFY_VERIFIED);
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
    assert_eq!(degraded.check.verify_state, VERIFY_DEGRADED);
    assert!(degraded.check.send_gate_ok);
    assert_eq!(degraded.check.grace_until_ms, 1200);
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
    assert_eq!(still_grace.check.verify_state, VERIFY_DEGRADED);
    assert!(still_grace.check.send_gate_ok);
    assert_eq!(still_grace.check.consecutive_fail_cnt, 2);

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
    assert_eq!(suspended.check.verify_state, VERIFY_SUSPENDED);
    assert!(!suspended.check.send_gate_ok);
    assert_eq!(suspended.check.consecutive_fail_cnt, 3);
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
    assert_eq!(recovered.check.verify_state, VERIFY_VERIFIED);
    assert!(recovered.check.send_gate_ok);
    assert_eq!(recovered.check.consecutive_fail_cnt, 0);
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
    assert!(
      fx.rel
        .kv()
        .get(b"verify/event/3", None, None)
        .await
        .expect("event")
        .is_some()
    );
  });
}

#[test]
fn if173_same_txn_atomicity_exact_rule_and_no_transition_delta() {
  block_on(async {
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
    assert_eq!(initial.check.verify_state, VERIFY_VERIFIED);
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
    assert_eq!(steady.check.verify_state, VERIFY_VERIFIED);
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
      let mut fut = core::pin::pin!(verify_domain(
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
    assert_eq!(grace_rep.check.verify_state, VERIFY_DEGRADED);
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
    assert_eq!(suspend_rep.check.verify_state, VERIFY_SUSPENDED);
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
    assert_eq!(recover_rep.check.verify_state, VERIFY_VERIFIED);
    assert_eq!(recover_rep.event_kind, Some("dns_recovered"));
    assert_eq!(emitter.envelope_li().len(), 1);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);
  });
}

#[test]
fn spf_lookup_depth_over_ten_is_rejected() {
  block_on(async {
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
    assert_eq!(report.check.verify_state, VERIFY_PENDING);
    assert_eq!(report.check.last_check_code & DIAG_SPF, DIAG_SPF);
    assert!(report.check.spf_lookup_cnt >= 10);
    assert!(!report.check.send_gate_ok);
    assert_eq!(
      report.check.next_check_ms,
      100 + VerifyConfig::default().retry_backoff_ms[0]
    );
  });
}

#[test]
fn node_patrol_updates_only_v6_ptr_ready() {
  block_on(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      node_host_li: vec![1],
      node_sample_cnt: 2,
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify");
    assert_eq!(report.check.verify_state, VERIFY_VERIFIED);

    let prefix = Prefix64::from_octets([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 1]);
    let mut txn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostIpRow::TABLE,
      )
      .await
      .expect("begin host");
    TestHostIpRow::put(
      &mut txn,
      &TestHostIpRow {
        host_id: 1,
        tenant_id: TenantId::ROOT.get(),
        host_name: "c-us-01".to_owned(),
        role_mask: 0b11,
        ipv4_raw: vec![198, 51, 100, 10],
        v6_prefix: Some(prefix.octets().to_vec()),
        v6_ptr_delegated: true,
        weight: 100,
        reported_ms: 1,
      },
    )
    .await
    .expect("put host");
    txn.commit().await.expect("commit host");

    let mut addr_li = Vec::new();
    for sample in 0..2_u64 {
      let iid = v6pool::derive_iid(1, sample + 1);
      let addr = prefix.compose(iid);
      addr_li.push(addr);
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "ptr.example.com");
    }
    for addr in &addr_li {
      fx.lookup.add_aaaa("ptr.example.com", *addr);
    }

    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 200)
      .await
      .expect("patrol");
    assert_eq!(out, vec![(1, true)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(health.v6_ptr_ready);
    assert_eq!(health.last_ptr_check_ms, 200);
    drop(rtxn);

    fx.lookup.clear_ptr();
    let out = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 300)
      .await
      .expect("patrol fail");
    assert_eq!(out, vec![(1, false)]);

    let rtxn = fx
      .rel
      .begin(
        TenantId::ROOT,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestHostHealthRow::TABLE,
      )
      .await
      .expect("read health 2");
    let health = TestHostHealthRow::get(
      &rtxn,
      &TestHostHealthRowKey {
        tenant_id: TenantId::ROOT.get(),
        host_id: 1,
      },
    )
    .await
    .expect("health")
    .expect("health exists");
    assert!(!health.v6_ptr_ready);
    drop(rtxn);

    // Malformed PTR labels must be rejected while valid uppercase trailing-dot PTR names pass.
    for addr in &addr_li {
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(*addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "bad..ptr.example");
    }
    let invalid_ptr = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 350)
      .await
      .expect("patrol invalid ptr syntax");
    assert_eq!(invalid_ptr, vec![(1, false)]);

    fx.lookup.clear_ptr();
    for addr in &addr_li {
      let mut buf = [0u8; v6pool::IP6_ARPA_MAX_LEN];
      let arpa = v6pool::encode_ip6_arpa(*addr, &mut buf).to_owned();
      fx.lookup.add_ptr(&arpa, "PTR.EXAMPLE.COM.");
    }
    let normalized_ptr = patrol_nodes(&fx.rel, &fx.cols, &fx.lookup, &cfg, 400)
      .await
      .expect("patrol normalized ptr");
    assert_eq!(normalized_ptr, vec![(1, true)]);

    let ctxn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDomainCheckRow::TABLE,
      )
      .await
      .expect("read check");
    let check = TestDomainCheckRow::get(
      &ctxn,
      &TestDomainCheckRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
      },
    )
    .await
    .expect("check")
    .expect("check exists");
    assert_eq!(check.verify_state, VERIFY_VERIFIED);
    assert!(check.send_gate_ok);
    let _: VerifyDomainCheck = VerifyDomainCheck {
      domain_id: check.domain_id,
      ..VerifyDomainCheck::default()
    };
  });
}

#[test]
fn if173_global_claim_conflict_and_recover_rollback_atomicity() {
  block_on(async {
    // 1. Cross-tenant global_name ownership conflict inside same RelTxn must fail ownership,
    //    keep state at VERIFY_PENDING, emit 0 events, and leave rival GlobalNameRow intact.
    let fx_conflict = fixture().await;
    let rival_tenant = TenantId::new(99).expect("rival");
    let mut gtxn = fx_conflict
      .rel
      .begin(
        rival_tenant,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin rival");
    GlobalNameRow::put(
      &mut gtxn,
      &GlobalNameRow {
        kind: 1,
        engine_id: EngineId::MAIL.get(),
        name: "example.com".to_owned(),
        tenant_id: rival_tenant.get(),
        subject_id: 777,
      },
    )
    .await
    .expect("put rival global name");
    gtxn.commit().await.expect("commit rival");

    let emitter_conflict = exact_degraded_emitter(fx_conflict.tenant_id, "sys/mail/example.com#*");
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 2,
      degraded_recheck_ms: 500,
      verified_recheck_ms: 6000,
      dkim_keyring: fx_conflict.keyring.clone(),
      ..VerifyConfig::default()
    };
    let conflict_rep = verify_domain(
      &fx_conflict.rel,
      &fx_conflict.cols,
      &fx_conflict.lookup,
      &emitter_conflict,
      &cfg,
      VerifyReq {
        tenant_id: fx_conflict.tenant_id,
        domain_id: fx_conflict.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("verify conflict");
    assert_eq!(conflict_rep.check.verify_state, VERIFY_PENDING);
    assert!(!conflict_rep.check.ownership_ok);
    assert!(!conflict_rep.check.send_gate_ok);
    assert!(conflict_rep.event_kind.is_none());
    assert_eq!(emitter_conflict.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx_conflict.kv).await, 0);

    // 2. VERIFY_SUSPENDED -> VERIFY_VERIFIED (`dns_recovered`) atomicity + rollback on pre-commit StaleEpoch.
    let fx = fixture().await;
    let cfg = VerifyConfig {
      dkim_keyring: fx.keyring.clone(),
      ..cfg
    };
    let emitter = exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_recovered");
    let ok1 = verify_domain(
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
    assert_eq!(ok1.check.verify_state, VERIFY_VERIFIED);

    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    let deg = verify_domain(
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
    .expect("degrade");
    assert_eq!(deg.event_kind, Some("dns_degraded"));
    let susp = verify_domain(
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
    assert_eq!(susp.check.verify_state, VERIFY_SUSPENDED);
    assert_eq!(susp.event_kind, Some("send_suspended"));
    // Neither dns_degraded nor send_suspended matched `#dns_recovered`.
    assert_eq!(emitter.envelope_li().len(), 0);
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Steady Suspended recheck emits 0 events.
    let steady_susp = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1350,
      },
    )
    .await
    .expect("steady suspend");
    assert_eq!(steady_susp.check.verify_state, VERIFY_SUSPENDED);
    assert!(steady_susp.event_kind.is_none());
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Recover DNS, but bump epoch right after staging `dns_recovered` -> atomic rollback.
    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    let fence_emitter = EpochBumpEmitter {
      inner: exact_degraded_emitter(fx.tenant_id, "sys/mail/example.com#dns_recovered"),
      kv: fx.kv.clone(),
      bump_to: Cell::new(Some(2)),
    };
    let rb_err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &fence_emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect_err("epoch bump must abort recover txn");
    assert!(rb_err.to_string().contains("stale epoch"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_SUSPENDED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 0);

    // Retry cleanly -> both VERIFY_VERIFIED and `dns_recovered` outbox row commit together.
    let rec = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1500,
      },
    )
    .await
    .expect("recover commit");
    assert_eq!(rec.check.verify_state, VERIFY_VERIFIED);
    assert_eq!(rec.event_kind, Some("dns_recovered"));
    assert_eq!(
      read_persisted_state(&fx.rel, fx.tenant_id, fx.domain_id).await,
      Some(VERIFY_VERIFIED)
    );
    assert_eq!(count_persisted_outbox_keys(&fx.kv).await, 1);
    assert_eq!(emitter.envelope_li()[0].source_path, "sys/mail/example.com");
  });
}

#[test]
fn dkim_verify_rejects_missing_keyring_and_tamper_and_supports_rotation() {
  use common::{TestDkimKeyRow, TestDkimKeyRowKey};
  block_on(async {
    let mut fx = fixture().await;
    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default(),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect_err("empty keyring must fail closed");
    assert!(matches!(err, Error::Crypto));

    let wrong_ver = DkimKeyring::with_key(2, [0x66_u8; 32]);
    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(wrong_ver),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 101,
      },
    )
    .await
    .expect_err("missing key version must fail closed");
    assert!(matches!(err, Error::Crypto));

    // Rotating keyring to v2 continues reading v1 ciphertext by enc_key_ver.
    fx.keyring.insert(2, [0x77_u8; 32]);
    let report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(fx.keyring.clone()),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 102,
      },
    )
    .await
    .expect("rotated keyring reads v1");
    assert!(report.check.dkim_s1_ok);

    // 1-bit tamper on stored enc_secret must fail AEAD authentication with Error::Crypto.
    let mut txn = fx
      .rel
      .begin(
        fx.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        TestDkimKeyRow::TABLE,
      )
      .await
      .expect("begin dkim");
    let mut row = TestDkimKeyRow::get(
      &txn,
      &TestDkimKeyRowKey {
        tenant_id: fx.tenant_id.get(),
        domain_id: fx.domain_id,
        slot: 0,
      },
    )
    .await
    .expect("get dkim")
    .expect("dkim exists");
    let last = row.enc_secret.len() - 1;
    row.enc_secret[last] ^= 0x01;
    TestDkimKeyRow::put(&mut txn, &row)
      .await
      .expect("put tampered dkim");
    txn.commit().await.expect("commit tampered");

    let err = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &VerifyConfig::default().with_dkim_keyring(fx.keyring),
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 103,
      },
    )
    .await
    .expect_err("1-bit tamper must fail closed");
    assert!(matches!(err, Error::Crypto));
  });
}

#[test]
fn ml15_verify_domain_rejects_multiple_dmarc_txt_and_allows_unrelated_txt() {
  block_on(async {
    let fx = fixture().await;
    let cfg = VerifyConfig::default().with_dkim_keyring(fx.keyring.clone());

    // Unrelated TXT alongside a single valid v=DMARC1 record must still pass.
    fx.lookup
      .add_txt("_dmarc.example.com", "v=unrelated; note=ok");
    let ok_report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("single valid dmarc plus unrelated txt passes");
    assert!(ok_report.check.dmarc_ok);
    assert_eq!(ok_report.check.verify_state, VERIFY_VERIFIED);

    // Adding a second v=DMARC1 record violates RFC 7489 section 6.6.3 and must fail DMARC check.
    fx.lookup
      .add_txt("_dmarc.example.com", "v=DMARC1; p=reject");
    let multi_report = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("duplicate dmarc returns degraded check report");
    assert!(!multi_report.check.dmarc_ok);
    assert_ne!(multi_report.check.last_check_code & DIAG_DMARC, 0);
    assert_eq!(multi_report.check.verify_state, VERIFY_DEGRADED);

    // Even when the second v=DMARC1 TXT is malformed alongside one valid record, reject both.
    let fx_mal = fixture().await;
    let cfg_mal = VerifyConfig::default().with_dkim_keyring(fx_mal.keyring.clone());
    fx_mal
      .lookup
      .add_txt("_dmarc.example.com", "v=DMARC1; bogus");
    let mal_report = verify_domain(
      &fx_mal.rel,
      &fx_mal.cols,
      &fx_mal.lookup,
      &NoopVerifyEmitter,
      &cfg_mal,
      VerifyReq {
        tenant_id: fx_mal.tenant_id,
        domain_id: fx_mal.domain_id,
        now_ms: 300,
      },
    )
    .await
    .expect("valid + malformed multiple dmarc returns failed check");
    assert!(!mal_report.check.dmarc_ok);
    assert_ne!(mal_report.check.last_check_code & DIAG_DMARC, 0);
    assert_eq!(mal_report.check.verify_state, VERIFY_PENDING);
  });
}
