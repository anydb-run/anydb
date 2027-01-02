//! Integration tests for `EM1_10` forwarding destination verification state machine,
//! anti-harassment rate limits, global token index, opt-out cooldown, bounce circuit breaking,
//! and lazy token reclamation.

use core::{
  future::Future,
  hint::spin_loop,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::crypto::sha256;
use anydb_mail_core::{
  ACTION_FORWARD, DkimKeyring, Error, FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED,
  FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, MailForwardTokenIdxRecord, MailForwardTokenIdxRecordKey,
  MailPlane, ROUTE_EXACT, RouteRuleReq, SUPPRESS_HARD_BOUNCE, SuppressRecipientReq,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{DatabaseId, SchemaId, TenantId};

const TEST_FWD_DEST_EXPIRED: u8 = 3;
const TEST_FWD_DEST_BOUNCED: u8 = 4;
const TEST_FWD_REVOKE_TENANT: u8 = 1;
const TEST_FWD_REVOKE_OPTOUT: u8 = 2;
const TEST_FWD_REVOKE_HARD_BOUNCE: u8 = 3;
const TEST_FWD_REVOKE_COMPLAINT: u8 = 4;
const TEST_TOKEN_TTL_MS: u64 = 24 * 3600 * 1000;
const TEST_RESEND_COOLDOWN_MS: u64 = 120 * 1000;
const TEST_RESEND_WINDOW_MS: u64 = 24 * 3600 * 1000;
const TEST_OPTOUT_COOLDOWN_MS: u64 = 30 * 24 * 3600 * 1000;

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

fn tenant(raw: u64) -> TenantId {
  TenantId::new(raw).expect("non-zero tenant")
}

fn plane() -> MailPlane<MemKvStore, MemObjStore> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
    .expect("mail plane")
    .with_dkim_keyring(DkimKeyring::with_key(1, [0x5a_u8; 32]))
}

async fn load_token_idx(
  p: &MailPlane<MemKvStore, MemObjStore>,
  raw_token: &[u8],
) -> Option<MailForwardTokenIdxRecord> {
  let txn = p
    .rel()
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      MailForwardTokenIdxRecord::TABLE,
    )
    .await
    .expect("begin token idx");
  let key = MailForwardTokenIdxRecordKey {
    token_hash: sha256(raw_token).to_vec(),
  };
  let row = MailForwardTokenIdxRecord::get(&txn, &key)
    .await
    .expect("get token idx");
  let _ = txn.rollback().await;
  row
}

#[test]
fn syntax_self_loop_and_sha256_token_storage() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(100);
    let other_tid = tenant(200);

    let (own_dom, _) = p
      .create_domain(tid, "self-pending.example", 0, 1, 1)
      .await
      .expect("own domain");
    let _ = own_dom;
    let (other_dom, _) = p
      .create_domain(other_tid, "hosted-global.example", 0, 1, 2)
      .await
      .expect("other domain");
    p.verify_domain(other_tid, other_dom.domain_id, 3)
      .await
      .expect("verify global domain");

    for bad in [
      "missing-at",
      "@remote.example",
      "user@localhost",
      "user@self-pending.example",
      "user@hosted-global.example",
    ] {
      assert!(
        matches!(
          p.add_forward_dest(tid, bad, 10).await,
          Err(Error::InvalidArgument(_))
        ),
        "expected InvalidArgument for {bad}"
      );
    }

    let (rec, confirm_tok, optout_tok) = p
      .add_forward_dest(tid, "Alice+Work@External.Example", 100)
      .await
      .expect("add valid dest");
    assert!(rec.dest_id > 0);
    assert_eq!(rec.dest_norm, "alice+work@external.example");
    assert_eq!(rec.verify_state, FWD_DEST_PENDING);
    assert_eq!(confirm_tok.len(), 32);
    assert_eq!(optout_tok.len(), 32);
    assert_ne!(confirm_tok, optout_tok);
    assert_eq!(
      sha256(b"abc"),
      [
        0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22,
        0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00,
        0x15, 0xad,
      ]
    );
    assert_eq!(
      rec.verify_token_hash,
      sha256(&confirm_tok).to_vec(),
      "only sha-256 digest may be persisted"
    );

    let confirm_idx = load_token_idx(&p, &confirm_tok)
      .await
      .expect("confirm token idx");
    assert_eq!(confirm_idx.tenant_id, tid.get());
    assert_eq!(confirm_idx.dest_norm, "alice+work@external.example");
    assert_eq!(confirm_idx.token_kind, FWD_TOKEN_CONFIRM);
    assert_eq!(confirm_idx.used_ms, 0);

    let optout_idx = load_token_idx(&p, &optout_tok)
      .await
      .expect("optout token idx");
    assert_eq!(optout_idx.token_kind, FWD_TOKEN_OPTOUT);
    assert_eq!(optout_idx.used_ms, 0);
  }));
}

#[test]
fn prefetch_safe_lookup_atomic_consume_no_replay_and_expiry() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(101);
    let (_, confirm_tok, optout_tok) = p
      .add_forward_dest(tid, "reader@ext.example", 1_000)
      .await
      .expect("add");

    // 3 GET prefetch lookups must not activate or consume the token.
    for check_ts in [1_100, 1_200, 1_300] {
      let idx = p
        .lookup_forward_token(&confirm_tok, check_ts)
        .await
        .expect("lookup")
        .expect("still active");
      assert_eq!(idx.used_ms, 0);
      assert!(
        !p.is_forward_dest_allowed(tid, "reader@ext.example")
          .await
          .expect("still blocked")
      );
    }

    // Wrong token kind rejected cleanly.
    assert!(matches!(
      p.consume_forward_token(&optout_tok, FWD_TOKEN_CONFIRM, "198.51.100.1", 1_400)
        .await,
      Err(Error::PermissionDenied)
    ));

    // POST confirm consumes atomically and records IP.
    let verified = p
      .consume_forward_token(&confirm_tok, FWD_TOKEN_CONFIRM, "203.0.113.10", 1_500)
      .await
      .expect("confirm");
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);
    assert_eq!(verified.verified_ip, "203.0.113.10");
    assert_eq!(verified.verified_ms, 1_500);
    assert!(verified.verify_token_hash.is_empty());

    // Replay must fail and lookup must return None.
    assert!(
      p.lookup_forward_token(&confirm_tok, 1_501)
        .await
        .expect("lookup after use")
        .is_none()
    );
    assert!(matches!(
      p.consume_forward_token(&confirm_tok, FWD_TOKEN_CONFIRM, "203.0.113.11", 1_502)
        .await,
      Err(Error::PermissionDenied)
    ));

    // Expired confirmation transitions state to FWD_DEST_EXPIRED.
    let (_, exp_tok, _) = p
      .add_forward_dest(tid, "late@ext.example", 2_000)
      .await
      .expect("add late");
    let expired_at = 2_000 + TEST_TOKEN_TTL_MS;
    assert!(matches!(
      p.consume_forward_token(&exp_tok, FWD_TOKEN_CONFIRM, "203.0.113.12", expired_at)
        .await,
      Err(Error::PermissionDenied)
    ));
    let late_row = p
      .get_forward_dest(tid, "late@ext.example")
      .await
      .expect("get late")
      .expect("exists");
    assert_eq!(late_row.verify_state, TEST_FWD_DEST_EXPIRED);
  }));
}

#[test]
fn anti_harassment_cooldown_resend_invalidation_and_tenant_daily_cap() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(102);
    let base_ts = 10_000;

    // 1. Add bob+one@ext.example (send #1).
    let (_, tok1, _) = p
      .add_forward_dest(tid, "bob+one@ext.example", base_ts)
      .await
      .expect("send 1");

    // 2. Cooldown blocks immediate resend and +tag variant within 120s.
    assert!(matches!(
      p.resend_forward_verify(tid, "bob+one@ext.example", base_ts + 30_000)
        .await,
      Err(Error::QuotaExceeded)
    ));
    assert!(matches!(
      p.add_forward_dest(tid, "bob+two@ext.example", base_ts + 30_000)
        .await,
      Err(Error::QuotaExceeded)
    ));

    // 3. Resend after 120s succeeds (send #2) and invalidates old token.
    let t2 = base_ts + TEST_RESEND_COOLDOWN_MS;
    let (_, tok2, _) = p
      .resend_forward_verify(tid, "bob+one@ext.example", t2)
      .await
      .expect("send 2");
    assert!(
      p.lookup_forward_token(&tok1, t2 + 1)
        .await
        .expect("lookup old")
        .is_none()
    );
    assert!(matches!(
      p.consume_forward_token(&tok1, FWD_TOKEN_CONFIRM, "198.51.100.2", t2 + 1)
        .await,
      Err(Error::PermissionDenied)
    ));

    // 4. Send #3 after another 120s succeeds; 4th send in 24h rejected (both resend and +tag add).
    let t3 = t2 + TEST_RESEND_COOLDOWN_MS;
    let (_, tok3, _) = p
      .resend_forward_verify(tid, "bob+one@ext.example", t3)
      .await
      .expect("send 3");
    let t4 = t3 + TEST_RESEND_COOLDOWN_MS;
    assert!(matches!(
      p.resend_forward_verify(tid, "bob+one@ext.example", t4)
        .await,
      Err(Error::QuotaExceeded)
    ));
    assert!(matches!(
      p.add_forward_dest(tid, "bob+two@ext.example", t4).await,
      Err(Error::QuotaExceeded)
    ));

    // After 24h window rolls over, resend succeeds again; verifying then blocks resend.
    let t5 = base_ts + TEST_RESEND_WINDOW_MS;
    let (_, tok4, _) = p
      .resend_forward_verify(tid, "bob+one@ext.example", t5)
      .await
      .expect("send after 24h");
    assert!(
      p.lookup_forward_token(&tok2, t5 + 1)
        .await
        .expect("tok2")
        .is_none()
    );
    assert!(
      p.lookup_forward_token(&tok3, t5 + 1)
        .await
        .expect("tok3")
        .is_none()
    );
    p.consume_forward_token(&tok4, FWD_TOKEN_CONFIRM, "198.51.100.3", t5 + 2)
      .await
      .expect("confirm latest");
    assert!(matches!(
      p.resend_forward_verify(tid, "bob+one@ext.example", t5 + 200_000)
        .await,
      Err(Error::Conflict)
    ));

    // 5. Single-tenant 24h 50-add cap enforcement.
    let cap_tid = tenant(103);
    for i in 0..50 {
      let addr = format!("dest{i}@bulk.example");
      p.add_forward_dest(cap_tid, &addr, base_ts + i as u64)
        .await
        .expect("within 50/day cap");
    }
    assert!(matches!(
      p.add_forward_dest(cap_tid, "dest50@bulk.example", base_ts + 1_000)
        .await,
      Err(Error::QuotaExceeded)
    ));
    assert!(
      p.add_forward_dest(
        cap_tid,
        "dest50@bulk.example",
        base_ts + TEST_RESEND_WINDOW_MS
      )
      .await
      .is_ok()
    );
  }));
}

#[test]
fn optout_cooldown_remove_cascade_and_bounce_circuit_breaker() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(104);
    let (dom, _) = p
      .create_domain(tid, "sender-dom.example", 0, 1, 1)
      .await
      .expect("dom");

    // 1. Add target, attach outbox id, verify, and create ACTION_FORWARD rule.
    let (_, confirm_tok, optout_tok) = p
      .add_forward_dest(tid, "target@ext.example", 1_000)
      .await
      .expect("add");
    p.attach_forward_verify_outbox(tid, "target@ext.example", 777, 1_010)
      .await
      .expect("attach outbox");
    let by_outbox = p
      .find_forward_dest_by_verify_outbox(tid, 777)
      .await
      .expect("find by outbox")
      .expect("found");
    assert_eq!(by_outbox.dest_norm, "target@ext.example");

    p.consume_forward_token(&confirm_tok, FWD_TOKEN_CONFIRM, "198.51.100.9", 1_020)
      .await
      .expect("verify");
    p.create_route_rule(&RouteRuleReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      priority: 1,
      match_kind: ROUTE_EXACT,
      match_pattern: "alias",
      action: ACTION_FORWARD,
      action_target: "target@ext.example",
      stop_on_match: true,
    })
    .await
    .expect("create rule");

    // Non-cascade remove rejected when enabled rule exists.
    assert!(matches!(
      p.remove_forward_dest(tid, "target@ext.example", false, 1_030)
        .await,
      Err(Error::Conflict)
    ));

    // One-click opt-out revokes destination, disables rules, and sets 30d cooldown.
    let opted_out = p
      .consume_forward_token(&optout_tok, FWD_TOKEN_OPTOUT, "", 2_000)
      .await
      .expect("optout");
    assert_eq!(opted_out.verify_state, FWD_DEST_REVOKED);
    assert_eq!(opted_out.revoked_reason, TEST_FWD_REVOKE_OPTOUT);
    assert_eq!(
      opted_out.optout_cooldown_until_ms,
      2_000 + TEST_OPTOUT_COOLDOWN_MS
    );
    assert!(
      !p.is_forward_dest_allowed(tid, "target@ext.example")
        .await
        .expect("blocked")
    );
    let rules = p
      .route_rules_of(tid, dom.domain_id)
      .await
      .expect("list rules");
    assert_eq!(rules.len(), 1);
    assert!(!rules[0].enabled, "opt-out must disable forwarding rule");

    // Re-adding (even with +tag) within 30d cooldown is denied; allowed after 30d.
    assert!(matches!(
      p.add_forward_dest(tid, "target+new@ext.example", 2_000 + 1_000_000)
        .await,
      Err(Error::PermissionDenied)
    ));
    let readd_ts = 2_000 + TEST_OPTOUT_COOLDOWN_MS;
    let (_, tok_re, _) = p
      .add_forward_dest(tid, "target@ext.example", readd_ts)
      .await
      .expect("re-add after 30d");
    p.consume_forward_token(&tok_re, FWD_TOKEN_CONFIRM, "198.51.100.10", readd_ts + 1)
      .await
      .expect("re-verify");
    p.create_route_rule(&RouteRuleReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      priority: 2,
      match_kind: ROUTE_EXACT,
      match_pattern: "alias2",
      action: ACTION_FORWARD,
      action_target: "target@ext.example",
      stop_on_match: true,
    })
    .await
    .expect("create rule 2");

    // 5xx hard bounce circuit-breaks target, writes mail_suppression, disables rule.
    let bounced = p
      .mark_forward_dest_bounced(
        tid,
        "target@ext.example",
        false,
        "550 5.1.1 user unknown",
        readd_ts + 100,
      )
      .await
      .expect("bounce");
    assert_eq!(bounced.verify_state, TEST_FWD_DEST_BOUNCED);
    assert_eq!(bounced.revoked_reason, TEST_FWD_REVOKE_HARD_BOUNCE);
    assert!(
      p.is_recipient_suppressed(tid, 0, "target@ext.example")
        .await
        .expect("suppressed")
    );
    assert!(matches!(
      p.add_forward_dest(tid, "target+retry@ext.example", readd_ts + 500_000)
        .await,
      Err(Error::Suppressed)
    ));
    let rules_after_bounce = p
      .route_rules_of(tid, dom.domain_id)
      .await
      .expect("rules after bounce");
    assert!(rules_after_bounce.iter().all(|r| !r.enabled));

    // ARF complaint circuit breaker + cascade remove test on a second target.
    let (_, tok_b, _) = p
      .add_forward_dest(tid, "fbl@ext.example", readd_ts + 10)
      .await
      .expect("add fbl");
    p.consume_forward_token(&tok_b, FWD_TOKEN_CONFIRM, "198.51.100.11", readd_ts + 11)
      .await
      .expect("verify fbl");
    p.create_route_rule(&RouteRuleReq {
      tenant_id: tid,
      domain_id: dom.domain_id,
      priority: 3,
      match_kind: ROUTE_EXACT,
      match_pattern: "fbl",
      action: ACTION_FORWARD,
      action_target: "fbl@ext.example",
      stop_on_match: true,
    })
    .await
    .expect("fbl rule");
    let removed = p
      .remove_forward_dest(tid, "fbl@ext.example", true, readd_ts + 20)
      .await
      .expect("cascade remove");
    assert_eq!(removed.verify_state, FWD_DEST_REVOKED);
    assert_eq!(removed.revoked_reason, TEST_FWD_REVOKE_TENANT);
    let complained = p
      .mark_forward_dest_bounced(tid, "fbl@ext.example", true, "arf abuse", readd_ts + 30)
      .await
      .expect("arf complaint");
    assert_eq!(complained.verify_state, TEST_FWD_DEST_BOUNCED);
    assert_eq!(complained.revoked_reason, TEST_FWD_REVOKE_COMPLAINT);
    assert!(
      p.is_recipient_suppressed(tid, 0, "fbl@ext.example")
        .await
        .expect("fbl suppressed")
    );
  }));
}

#[test]
fn admin_bypass_gate_and_reclaim_expired_forward_tokens() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(105);
    let other_tid = tenant(106);

    // Non-root without CAP_PLATFORM_ADMIN is rejected.
    assert!(matches!(
      p.allow_forward_dest_by_operator(other_tid, false, tid, "vip@ext.example", 500)
        .await,
      Err(Error::PermissionDenied)
    ));

    // ROOT or platform-admin succeeds with audit marker in verified_ip.
    let by_root = p
      .allow_forward_dest_by_operator(TenantId::ROOT, false, tid, "vip1@ext.example", 501)
      .await
      .expect("root bypass");
    assert!(by_root.admin_bypass);
    assert!(by_root.verified_ip.starts_with("admin-bypass:tenant="));

    let by_op = p
      .allow_forward_dest_by_operator(other_tid, true, tid, "vip2@ext.example", 502)
      .await
      .expect("platform admin bypass");
    assert!(by_op.admin_bypass);
    assert_eq!(by_op.verified_ip, "admin-bypass:tenant=106");

    // Token index reclamation deletes consumed & expired entries, retains live opt-out token.
    let (_, confirm_used, optout_live) = p
      .add_forward_dest(tid, "reclaim1@ext.example", 1_000)
      .await
      .expect("add 1");
    let (_, confirm_exp, optout_live2) = p
      .add_forward_dest(tid, "reclaim2@ext.example", 1_000)
      .await
      .expect("add 2");
    p.consume_forward_token(&confirm_used, FWD_TOKEN_CONFIRM, "203.0.113.50", 1_100)
      .await
      .expect("consume 1");

    // Confirm token 2 expires at 1_000 + 24h; opt-out tokens expire at 1_000 + 365d.
    let sweep_ts = 1_000 + TEST_TOKEN_TTL_MS;
    let reclaimed = p
      .reclaim_expired_forward_tokens(100, sweep_ts)
      .await
      .expect("reclaim tokens");
    assert_eq!(reclaimed, 2);
    assert!(load_token_idx(&p, &confirm_used).await.is_none());
    assert!(load_token_idx(&p, &confirm_exp).await.is_none());
    assert!(load_token_idx(&p, &optout_live).await.is_some());
    assert!(load_token_idx(&p, &optout_live2).await.is_some());
  }));
}

#[test]
fn plus_tag_bounce_and_complaint_block_readd_and_resend() {
  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(107);
    let ts = 10_000_u64;

    // 1. Hard bounce on a +tag destination writes mail_suppression under full dest_norm.
    p.add_forward_dest(tid, "alice+tag@ext.example", ts)
      .await
      .expect("add +tag");
    let bounced = p
      .mark_forward_dest_bounced(
        tid,
        "alice+tag@ext.example",
        false,
        "550 5.1.1 no such user",
        ts + 100,
      )
      .await
      .expect("bounce +tag");
    assert_eq!(bounced.verify_state, TEST_FWD_DEST_BOUNCED);
    assert!(matches!(
      p.add_forward_dest(tid, "alice+tag@ext.example", ts + 200_000)
        .await,
      Err(Error::Suppressed)
    ));
    assert!(matches!(
      p.resend_forward_verify(tid, "alice+tag@ext.example", ts + 200_000)
        .await,
      Err(Error::PermissionDenied)
    ));

    // 2. Complaint on a +tag destination also blocks subsequent add and pending resend.
    p.add_forward_dest(tid, "carol+news@ext.example", ts)
      .await
      .expect("add carol+news");
    p.add_forward_dest(tid, "carol+pending@ext.example", ts + 120_000)
      .await
      .expect("add carol+pending");
    let complained = p
      .mark_forward_dest_bounced(
        tid,
        "carol+news@ext.example",
        true,
        "arf complaint",
        ts + 120_100,
      )
      .await
      .expect("complaint +tag");
    assert_eq!(complained.verify_state, TEST_FWD_DEST_BOUNCED);
    assert!(matches!(
      p.add_forward_dest(tid, "carol+news@ext.example", ts + 400_000)
        .await,
      Err(Error::Suppressed)
    ));
    assert!(matches!(
      p.resend_forward_verify(tid, "carol+news@ext.example", ts + 400_000)
        .await,
      Err(Error::PermissionDenied)
    ));
    // Verify check_rate_limits_in_txn rejects a pending +tag entry when suppressed by dest_norm.
    p.suppress_recipient(&SuppressRecipientReq {
      tenant_id: tid,
      account_id: 0,
      rcpt: "carol+pending@ext.example",
      reason: SUPPRESS_HARD_BOUNCE,
      detail: "direct suppression",
      now_ms: ts + 120_150,
    })
    .await
    .expect("suppress pending +tag");
    assert!(matches!(
      p.resend_forward_verify(tid, "carol+pending@ext.example", ts + 400_000)
        .await,
      Err(Error::Suppressed)
    ));
  }));
}

#[test]
fn gv10_37_is_forward_dest_allowed_rejects_unknown_state_under_admin_bypass() {
  use anydb_mail_core::MailForwardDestRecord;

  block_on(Box::pin(async {
    let p = plane();
    let tid = tenant(44);
    let ts = 1_700_000_000_000_u64;
    let (..) = p
      .add_forward_dest(tid, "bypass-probe@ext.example", ts)
      .await
      .expect("add dest");
    let mut row = p
      .get_forward_dest(tid, "bypass-probe@ext.example")
      .await
      .expect("get")
      .expect("exists");

    // Pending with admin_bypass = true is allowed; revoked/expired/bounced/unknown states must be rejected.
    row.admin_bypass = true;
    for (state, expected) in [
      (FWD_DEST_PENDING, true),
      (FWD_DEST_VERIFIED, true),
      (FWD_DEST_REVOKED, false),
      (TEST_FWD_DEST_EXPIRED, false),
      (TEST_FWD_DEST_BOUNCED, false),
      (5_u8, false),
      (6_u8, false),
      (12_u8, false),
      (u8::MAX, false),
    ] {
      row.verify_state = state;
      let mut txn = p
        .rel()
        .begin(
          tid,
          DatabaseId::new(1),
          SchemaId::new(1),
          MailForwardDestRecord::TABLE,
        )
        .await
        .expect("txn");
      MailForwardDestRecord::put(&mut txn, &row)
        .await
        .expect("put");
      txn.commit().await.expect("commit");
      assert_eq!(
        p.is_forward_dest_allowed(tid, "bypass-probe@ext.example")
          .await
          .expect("allowed check"),
        expected,
        "unexpected result for verify_state={state} with admin_bypass=true"
      );
    }
  }));
}
