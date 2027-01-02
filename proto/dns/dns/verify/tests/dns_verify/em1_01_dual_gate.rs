//! EM1_01 dual-gate verification tests: recv-only, send-only, and isolated fault degradation.

use anydb_dns_verify::{DIAG_DKIM, DIAG_MX, DIAG_SPF};
use anydb_spi_rel::RelRow;

use super::*;
use crate::common::{FakeLookup, Fixture, TestMailDomainRow, TestMailDomainRowKey};

const BIND_MODE_RECV_ONLY: u8 = 1;
const BIND_MODE_SEND_ONLY: u8 = 2;
const BIND_MODE_BOTH: u8 = 3;

async fn set_domain_bind_mode(fx: &Fixture, bind_mode: u8) {
  let mut txn = fx
    .rel
    .begin(
      fx.tenant_id,
      DatabaseId::new(1),
      SchemaId::new(1),
      TestMailDomainRow::TABLE,
    )
    .await
    .expect("begin dom");
  let mut row = TestMailDomainRow::get(
    &txn,
    &TestMailDomainRowKey {
      tenant_id: fx.tenant_id.get(),
      domain_id: fx.domain_id,
    },
  )
  .await
  .expect("get dom")
  .expect("dom exists");
  row.bind_mode = bind_mode;
  row.user_recv_enabled = matches!(bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH);
  row.user_send_enabled = matches!(bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH);
  TestMailDomainRow::put(&mut txn, &row)
    .await
    .expect("put dom");
  txn.commit().await.expect("commit dom");
}

#[test]
fn em1_01_recv_only_and_send_only_modes_claim_global_independently() {
  block_on(Box::pin(async {
    // 1. Recv-only: ONLY _anydb-verify and MX configured (zero DKIM/RP/SPF/DMARC).
    let fx_recv = fixture().await;
    set_domain_bind_mode(&fx_recv, BIND_MODE_RECV_ONLY).await;
    let recv_lookup = FakeLookup::new();
    recv_lookup.add_txt("_anydb-verify.example.com", &fx_recv.token_hex);
    recv_lookup.add_mx("example.com", "mx.example.com");

    let cfg_recv = VerifyConfig::default().with_dkim_keyring(fx_recv.keyring.clone());
    let rep_recv = verify_domain(
      &fx_recv.rel,
      &fx_recv.cols,
      &recv_lookup,
      &NoopVerifyEmitter,
      &cfg_recv,
      VerifyReq {
        tenant_id: fx_recv.tenant_id,
        domain_id: fx_recv.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("recv-only verify");
    assert_eq!(rep_recv.check.last_check_code, 0);
    assert!(rep_recv.check.ownership_ok);
    assert!(rep_recv.check.mx_ok);
    assert!(rep_recv.check.recv_gate_ok);
    assert_eq!(rep_recv.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(!rep_recv.check.send_gate_ok);
    assert_eq!(rep_recv.check.send_verify_state, VERIFY_PENDING);

    let gtxn = fx_recv
      .rel
      .begin(
        fx_recv.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin global");
    let global = GlobalNameRow::get(
      &gtxn,
      &GlobalNameRowKey {
        kind: 1,
        engine_id: EngineId::MAIL.get(),
        name: "example.com".to_owned(),
      },
    )
    .await
    .expect("global")
    .expect("recv-only claimed global_name");
    assert_eq!(global.tenant_id, fx_recv.tenant_id.get());

    // 2. Send-only: _anydb-verify + DKIM + RP + SPF + DMARC with third-party MX (no AnyDB MX).
    let fx_send = fixture().await;
    set_domain_bind_mode(&fx_send, BIND_MODE_SEND_ONLY).await;
    let send_lookup = FakeLookup::new();
    send_lookup.add_txt("_anydb-verify.example.com", &fx_send.token_hex);
    send_lookup.add_cname("s1._domainkey.example.com", "dkim-key.example.com");
    send_lookup.add_txt("dkim-key.example.com", &fx_send.dkim_txt);
    send_lookup.add_cname("b.example.com", "mail.example.com");
    send_lookup.add_txt("_spf.example.com", "v=spf1 -all");
    send_lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    send_lookup.add_mx("example.com", "aspmx.l.google.com");

    let cfg_send = VerifyConfig::default().with_dkim_keyring(fx_send.keyring.clone());
    let rep_send = verify_domain(
      &fx_send.rel,
      &fx_send.cols,
      &send_lookup,
      &NoopVerifyEmitter,
      &cfg_send,
      VerifyReq {
        tenant_id: fx_send.tenant_id,
        domain_id: fx_send.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("send-only verify");
    assert_eq!(rep_send.check.last_check_code, 0);
    assert!(rep_send.check.ownership_ok);
    assert!(rep_send.check.send_gate_ok);
    assert_eq!(rep_send.check.send_verify_state, VERIFY_VERIFIED);
    assert!(!rep_send.check.recv_gate_ok);
    assert_eq!(rep_send.check.recv_verify_state, VERIFY_PENDING);

    let gtxn_send = fx_send
      .rel
      .begin(
        fx_send.tenant_id,
        DatabaseId::new(1),
        SchemaId::new(1),
        GlobalNameRow::TABLE,
      )
      .await
      .expect("begin global send");
    assert!(
      GlobalNameRow::get(
        &gtxn_send,
        &GlobalNameRowKey {
          kind: 1,
          engine_id: EngineId::MAIL.get(),
          name: "example.com".to_owned(),
        },
      )
      .await
      .expect("global")
      .is_some()
    );
  }));
}

#[test]
fn em1_01_both_mode_isolates_send_and_recv_degradation() {
  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      grace_ms: 1000,
      max_fail_cnt: 2,
      degraded_recheck_ms: 200,
      verified_recheck_ms: 5000,
      dkim_keyring: fx.keyring.clone(),
      ..VerifyConfig::default()
    };
    let ok = verify_domain(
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
    .expect("initial both verify");
    assert!(ok.check.recv_gate_ok);
    assert!(ok.check.send_gate_ok);

    // 1. Break DKIM + SPF: only send gate degrades -> suspends; recv gate stays VERIFIED + open.
    fx.lookup.set_txt("dkim-key.example.com", &["v=DKIM1; p="]);
    fx.lookup.set_txt("_spf.example.com", &[]);
    let deg_send = verify_domain(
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
    .expect("send degrade");
    assert_eq!(deg_send.check.send_verify_state, VERIFY_DEGRADED);
    assert!(deg_send.check.send_gate_ok);
    assert_eq!(deg_send.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(deg_send.check.recv_gate_ok);
    assert_ne!(deg_send.check.last_check_code & DIAG_DKIM, 0);
    assert_ne!(deg_send.check.last_check_code & DIAG_SPF, 0);

    let susp_send = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("send suspend");
    assert_eq!(susp_send.check.send_verify_state, VERIFY_SUSPENDED);
    assert!(!susp_send.check.send_gate_ok);
    assert_eq!(susp_send.check.recv_verify_state, VERIFY_VERIFIED);
    assert!(susp_send.check.recv_gate_ok);
    assert_eq!(susp_send.event_kind, Some("send_suspended"));

    // 2. Restore DKIM + SPF, then break MX: only recv gate degrades -> suspends; send stays open.
    fx.lookup.set_txt("dkim-key.example.com", &[&fx.dkim_txt]);
    fx.lookup.set_txt("_spf.example.com", &["v=spf1 -all"]);
    let rec_send = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1400,
      },
    )
    .await
    .expect("send recover");
    assert_eq!(rec_send.check.send_verify_state, VERIFY_VERIFIED);
    assert!(rec_send.check.send_gate_ok);
    assert_eq!(rec_send.event_kind, Some("dns_recovered"));

    let fx_mx = fixture().await;
    verify_domain(
      &fx_mx.rel,
      &fx_mx.cols,
      &fx_mx.lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx_mx.tenant_id,
        domain_id: fx_mx.domain_id,
        now_ms: 100,
      },
    )
    .await
    .expect("both ok");
    let no_mx_lookup = FakeLookup::new();
    no_mx_lookup.add_txt("_anydb-verify.example.com", &fx_mx.token_hex);
    no_mx_lookup.add_txt("_spf.example.com", "v=spf1 -all");
    no_mx_lookup.add_txt("_dmarc.example.com", "v=DMARC1; p=none");
    no_mx_lookup.add_cname("b.example.com", "mail.example.com");
    no_mx_lookup.add_cname("s1._domainkey.example.com", "dkim-key.example.com");
    no_mx_lookup.add_txt("dkim-key.example.com", &fx_mx.dkim_txt);

    let deg_recv = verify_domain(
      &fx_mx.rel,
      &fx_mx.cols,
      &no_mx_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx_mx.tenant_id,
        domain_id: fx_mx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("recv degrade");
    assert_eq!(deg_recv.check.recv_verify_state, VERIFY_DEGRADED);
    assert!(deg_recv.check.recv_gate_ok);
    assert_eq!(deg_recv.check.send_verify_state, VERIFY_VERIFIED);
    assert!(deg_recv.check.send_gate_ok);
    assert_ne!(deg_recv.check.last_check_code & DIAG_MX, 0);

    let susp_recv = verify_domain(
      &fx_mx.rel,
      &fx_mx.cols,
      &no_mx_lookup,
      &NoopVerifyEmitter,
      &cfg,
      VerifyReq {
        tenant_id: fx_mx.tenant_id,
        domain_id: fx_mx.domain_id,
        now_ms: 1300,
      },
    )
    .await
    .expect("recv suspend");
    assert_eq!(susp_recv.check.recv_verify_state, VERIFY_SUSPENDED);
    assert!(!susp_recv.check.recv_gate_ok);
    assert_eq!(susp_recv.check.send_verify_state, VERIFY_VERIFIED);
    assert!(susp_recv.check.send_gate_ok);
    assert_eq!(susp_recv.event_kind, Some("recv_suspended"));
  }));
}

#[test]
fn gv8_38_simultaneous_dual_gate_suspension_emits_both_send_and_recv_events() {
  use core::cell::RefCell;

  use anydb_spi_proto::{EventEmitSpi, EventStageReq, EventTxnSink, ProtoResult};
  use anydb_spi_tenant::TriggerCtx;
  use anydb_spi_type::{EngineId, TenantId};

  struct CaptureEmitter {
    events: RefCell<Vec<(String, String)>>,
  }

  impl EventEmitSpi for CaptureEmitter {
    fn has_rules(&self, _tenant_id: TenantId, _engine_id: EngineId, _is_sys: bool) -> bool {
      true
    }

    fn stage_in_txn<S: EventTxnSink>(
      &self,
      _sink: &mut S,
      _ctx: &TriggerCtx,
      req: &EventStageReq<'_>,
    ) -> ProtoResult<usize> {
      let json = String::from_utf8(req.input.payload.to_vec()).expect("utf8 event");
      self
        .events
        .borrow_mut()
        .push((req.input.event_kind.to_owned(), json));
      Ok(1)
    }
  }

  block_on(Box::pin(async {
    let fx = fixture().await;
    let cfg = VerifyConfig {
      grace_ms: 1_000,
      max_fail_cnt: 2,
      ..VerifyConfig::default()
    }
    .with_dkim_keyring(fx.keyring.clone());
    let emitter = CaptureEmitter {
      events: RefCell::new(Vec::new()),
    };

    // 1. Both gates pass initially -> Verified.
    let init = verify_domain(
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
    assert_eq!(init.check.recv_verify_state, VERIFY_VERIFIED);
    assert_eq!(init.check.send_verify_state, VERIFY_VERIFIED);
    assert!(emitter.events.borrow().is_empty());

    // 2. Drop ownership TXT so both recv & send fail simultaneously -> single deduplicated dns_degraded.
    let empty_lookup = FakeLookup::new();
    let degraded = verify_domain(
      &fx.rel,
      &fx.cols,
      &empty_lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 200,
      },
    )
    .await
    .expect("dual degrade");
    assert_eq!(degraded.check.recv_verify_state, VERIFY_DEGRADED);
    assert_eq!(degraded.check.send_verify_state, VERIFY_DEGRADED);
    assert_eq!(degraded.event_kind_li, vec!["dns_degraded"]);
    assert_eq!(emitter.events.borrow().len(), 1);
    assert_eq!(emitter.events.borrow()[0].0, "dns_degraded");
    emitter.events.borrow_mut().clear();

    // 3. Past grace window with max_fail_cnt=2: both suspend -> BOTH send_suspended and recv_suspended emitted.
    let suspended = verify_domain(
      &fx.rel,
      &fx.cols,
      &empty_lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_300,
      },
    )
    .await
    .expect("dual suspend");
    assert_eq!(suspended.check.recv_verify_state, VERIFY_SUSPENDED);
    assert_eq!(suspended.check.send_verify_state, VERIFY_SUSPENDED);
    assert_eq!(
      suspended.event_kind_li,
      vec!["send_suspended", "recv_suspended"]
    );
    let staged_kinds: Vec<String> = emitter
      .events
      .borrow()
      .iter()
      .map(|(k, _)| k.clone())
      .collect();
    assert_eq!(staged_kinds, vec!["send_suspended", "recv_suspended"]);
    emitter.events.borrow_mut().clear();

    // 4. Restore DNS -> single deduplicated dns_recovered.
    let recovered = verify_domain(
      &fx.rel,
      &fx.cols,
      &fx.lookup,
      &emitter,
      &cfg,
      VerifyReq {
        tenant_id: fx.tenant_id,
        domain_id: fx.domain_id,
        now_ms: 1_400,
      },
    )
    .await
    .expect("dual recover");
    assert_eq!(recovered.event_kind_li, vec!["dns_recovered"]);
    assert_eq!(emitter.events.borrow().len(), 1);
    assert_eq!(emitter.events.borrow()[0].0, "dns_recovered");
  }));
}
