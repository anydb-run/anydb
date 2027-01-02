//! GV2_35 Slice 1 integration tests: max-hop DSN double-bounce suppression,
//! query/form parameter robustness, RFC 8259 JSON token extraction, and
//! single-transaction `verify_outbox_id` binding inside `queue_forward_verify_email`.

mod support;

use core::{
  error::Error as StdError,
  future::Future,
  hint::spin_loop,
  net::{IpAddr, Ipv4Addr},
  pin::pin,
  str::from_utf8,
  task::{Context, Poll, Waker},
};

use anydb_mail_core::{
  Error as MailCoreError, FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED,
  MAX_MAIL_HOP_DEPTH, MailPlane, OutboxReq, QuotaTrafficKind, blob_ref, forward_object_key,
  placement_for_size,
};
use anydb_mail_route::BounceClass;
use anydb_mail_server::{
  FORWARD_CONFIRM_PATH, FORWARD_OPTOUT_PATH, ForwardHttpReq, OutboxFailureReq, QueueVerifyEmailReq,
  decode_forward_token_hex, dispatch_forward_http, encode_forward_token_hex,
  process_outbox_failure, queue_forward_verify_email,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ListPageReq, ObjKey, ObjStore, PutCond};
use anydb_spi_type::TenantId;
use support::TestNoopEmitter;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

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

fn new_plane() -> Result<MailPlane<MemKvStore, MemObjStore>, MailCoreError> {
  MailPlane::new(MemKvStore::new(), MemObjStore::new())
}

#[test]
fn gv2_35_forward_token_hex_roundtrip_and_rejects_malformed() {
  let raw: Vec<u8> = (0..32).collect();
  let hex = encode_forward_token_hex(&raw);
  assert_eq!(
    decode_forward_token_hex(&hex).as_deref(),
    Some(raw.as_slice())
  );
  assert_eq!(
    decode_forward_token_hex(&format!(" {} ", hex.to_ascii_uppercase())).as_deref(),
    Some(raw.as_slice())
  );
  assert!(decode_forward_token_hex(&hex[..62]).is_none());
  assert!(decode_forward_token_hex(&format!("{}zz", &hex[..62])).is_none());
}

fn client_ip() -> Option<IpAddr> {
  Some(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 7)))
}

#[test]
fn gv2_35_dsn_max_hop_drops_external_dsn_and_returns_ok() -> TestResult {
  block_on(async {
    let plane = new_plane()?;
    let tid = TenantId::new(11).ok_or("invalid tenant id")?;
    let now_ms = 1_700_000_100_000_u64;
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, now_ms)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "bounce-host.example", 0, 1, now_ms)
      .await?;

    let payload = b"From: <sender@external.example>\r\nTo: <bad@remote.example>\r\n\r\nhello";
    let key_text = forward_object_key(tid.get(), 9001);
    let obj_key = ObjKey::parse(&key_text)?;
    let _ = plane
      .obj()
      .put(&obj_key, payload, PutCond::if_absent())
      .await?;
    let rcpt = vec![String::from("bad@remote.example")];
    let outbox = plane
      .create_outbox(&OutboxReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        account_id: None,
        message_id: 0,
        envelope_from: "sender@external.example",
        rcpt_domain: "remote.example",
        rcpt_to_li: &rcpt,
        raw_blob_ref: blob_ref(1, &key_text, payload, placement_for_size(payload.len())),
        trace_id: 77,
        hop_depth: MAX_MAIL_HOP_DEPTH - 1,
        now_ms,
      })
      .await?;

    let outcome = process_outbox_failure(
      &plane,
      &OutboxFailureReq {
        tenant_id: tid,
        outbox: &outbox,
        smtp_code: Some(550),
        enhanced_code: Some("5.1.1"),
        diagnostic: "550 5.1.1 User unknown",
        orig_headers: Some(b"From: <sender@external.example>\r\n"),
        reporting_mta: "mx.bounce-host.example",
        bucket_resource_id: 1,
        now_ms: now_ms + 1_000,
        mark_message_bounced: false,
      },
    )
    .await?;

    assert_eq!(outcome.bounce_class, BounceClass::InvalidRecipient);
    assert_eq!(outcome.suppressed_cnt, 1);
    assert!(outcome.dsn_raw.is_none());
    assert!(outcome.local_message_id.is_none());
    assert!(outcome.dsn_outbox_id.is_none());
    assert!(
      plane
        .is_recipient_suppressed(tid, 0, "bad@remote.example")
        .await?
    );
    assert_eq!(plane.list_outbox(tid).await?.len(), 1);
    Ok(())
  })
}

#[test]
fn gv2_35_http_query_and_form_do_not_truncate_after_bare_or_malformed_params() -> TestResult {
  block_on(async {
    let plane = new_plane()?;
    let emitter = TestNoopEmitter;
    let tid = TenantId::new(12).ok_or("invalid tenant id")?;
    let now_ms = 1_700_000_200_000_u64;

    let (row, confirm_raw, optout_raw) = plane
      .add_forward_dest(tid, "user.one@remote.example", now_ms)
      .await?;
    assert_eq!(row.verify_state, FWD_DEST_PENDING);
    let confirm_hex = encode_forward_token_hex(&confirm_raw);
    let optout_hex = encode_forward_token_hex(&optout_raw);

    let get_query = format!("flag_only&broken%ZZ&extra=1&t={confirm_hex}");
    let get_resp = dispatch_forward_http(
      &plane,
      &emitter,
      &ForwardHttpReq {
        method: "GET",
        path: FORWARD_CONFIRM_PATH,
        query: &get_query,
        headers: &[],
        body: b"",
        peer_ip: client_ip(),
        trust_proxy_ip: false,
        now_ms: now_ms + 100,
      },
    )
    .await
    .ok_or("expected GET confirm response")?;
    assert_eq!(get_resp.status, 200);
    let get_html = from_utf8(&get_resp.body)?;
    assert!(get_html.contains("user.one@remote.example"));

    let form_body = format!("standalone_flag&bad%2&t={confirm_hex}");
    let post_resp = dispatch_forward_http(
      &plane,
      &emitter,
      &ForwardHttpReq {
        method: "POST",
        path: FORWARD_CONFIRM_PATH,
        query: "",
        headers: &[("content-type", "application/x-www-form-urlencoded")],
        body: form_body.as_bytes(),
        peer_ip: client_ip(),
        trust_proxy_ip: false,
        now_ms: now_ms + 200,
      },
    )
    .await
    .ok_or("expected POST confirm response")?;
    assert_eq!(post_resp.status, 200);
    let confirmed = plane
      .get_forward_dest(tid, "user.one@remote.example")
      .await?
      .ok_or("missing dest after confirm")?;
    assert_eq!(confirmed.verify_state, FWD_DEST_VERIFIED);

    let optout_body = format!("bare&bad%ZZ&t={optout_hex}");
    let optout_resp = dispatch_forward_http(
      &plane,
      &emitter,
      &ForwardHttpReq {
        method: "POST",
        path: FORWARD_OPTOUT_PATH,
        query: "",
        headers: &[
          ("list-unsubscribe-post", "List-Unsubscribe=One-Click"),
          ("content-type", "application/x-www-form-urlencoded"),
        ],
        body: optout_body.as_bytes(),
        peer_ip: client_ip(),
        trust_proxy_ip: false,
        now_ms: now_ms + 300,
      },
    )
    .await
    .ok_or("expected POST optout response")?;
    assert_eq!(optout_resp.status, 200);
    let revoked = plane
      .get_forward_dest(tid, "user.one@remote.example")
      .await?
      .ok_or("missing dest after optout")?;
    assert_eq!(revoked.verify_state, FWD_DEST_REVOKED);

    // Malformed UTF-8 (%FF) and truncated % escape must be rejected cleanly with 400.
    for bad_query in ["t=%FF", "t=%2", "t=ab+cd"] {
      let resp = dispatch_forward_http(
        &plane,
        &emitter,
        &ForwardHttpReq {
          method: "GET",
          path: FORWARD_CONFIRM_PATH,
          query: bad_query,
          headers: &[],
          body: b"",
          peer_ip: client_ip(),
          trust_proxy_ip: false,
          now_ms: now_ms + 350,
        },
      )
      .await
      .ok_or("expected GET error response")?;
      assert_eq!(resp.status, 400);
    }
    Ok(())
  })
}

#[test]
fn gv2_35_http_json_parser_boundaries_and_nested_isolation() -> TestResult {
  block_on(async {
    let plane = new_plane()?;
    let emitter = TestNoopEmitter;
    let tid = TenantId::new(13).ok_or("invalid tenant id")?;
    let now_ms = 1_700_000_300_000_u64;

    let (_, confirm_raw, _) = plane
      .add_forward_dest(tid, "json.user@remote.example", now_ms)
      .await?;
    let confirm_hex = encode_forward_token_hex(&confirm_raw);

    let bad_payloads = [
      format!(r#"{{"t":"{confirm_hex}",}}"#),
      format!(r#"{{"t":"{confirm_hex}"}} trailing"#),
      format!(r#"{{"nested":{{"t":"{confirm_hex}"}}}}"#),
      String::from(r#"{"t":123}"#),
      format!(r#"["{confirm_hex}"]"#),
    ];
    for payload in &bad_payloads {
      let resp = dispatch_forward_http(
        &plane,
        &emitter,
        &ForwardHttpReq {
          method: "POST",
          path: FORWARD_CONFIRM_PATH,
          query: "",
          headers: &[("content-type", "application/json")],
          body: payload.as_bytes(),
          peer_ip: client_ip(),
          trust_proxy_ip: false,
          now_ms: now_ms + 50,
        },
      )
      .await
      .ok_or("expected 400 JSON error response")?;
      assert_eq!(resp.status, 400);
    }

    let still_pending = plane
      .get_forward_dest(tid, "json.user@remote.example")
      .await?
      .ok_or("missing dest after bad JSON")?;
    assert_eq!(still_pending.verify_state, FWD_DEST_PENDING);

    let dummy_hex = "0".repeat(64);
    let ok_json = format!(
      r#"{{"note":"a, \"quoted\": }}","nested":{{"t":"{dummy_hex}"}},"arr":[-1.5e2,true,false,null],"\u0074":"{confirm_hex}"}}"#
    );
    let ok_resp = dispatch_forward_http(
      &plane,
      &emitter,
      &ForwardHttpReq {
        method: "POST",
        path: FORWARD_CONFIRM_PATH,
        query: "",
        headers: &[("content-type", "application/json")],
        body: ok_json.as_bytes(),
        peer_ip: client_ip(),
        trust_proxy_ip: false,
        now_ms: now_ms + 100,
      },
    )
    .await
    .ok_or("expected 200 JSON confirm response")?;
    assert_eq!(ok_resp.status, 200);
    let verified = plane
      .get_forward_dest(tid, "json.user@remote.example")
      .await?
      .ok_or("missing dest after valid JSON")?;
    assert_eq!(verified.verify_state, FWD_DEST_VERIFIED);
    Ok(())
  })
}

#[test]
fn gv2_35_queue_verify_email_binds_outbox_atomically_and_rolls_back_on_quota_fail() -> TestResult {
  block_on(async {
    let plane = new_plane()?;
    let tid = TenantId::new(14).ok_or("invalid tenant id")?;
    let now_ms = 1_700_000_400_000_u64;
    plane
      .create_ip_pool(TenantId::ROOT, "default", true, true, now_ms)
      .await?;
    let (dom, _) = plane
      .create_domain(tid, "verify-sender.example", 0, 1, now_ms)
      .await?;
    let (_, c1, o1) = plane
      .add_forward_dest(tid, "atomic.dest@remote.example", now_ms)
      .await?;

    let (built1, outbox1) = queue_forward_verify_email(
      &plane,
      &QueueVerifyEmailReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        bucket_resource_id: 1,
        sender_domain: "verify-sender.example",
        recipient: "atomic.dest@remote.example",
        public_base_url: "https://mail.verify-sender.example",
        confirm_token: &c1,
        optout_token: &o1,
        hostname: "mx.verify-sender.example",
        now_ms,
      },
    )
    .await?;
    assert_eq!(built1.recipient, "atomic.dest@remote.example");
    let dest1 = plane
      .get_forward_dest(tid, "atomic.dest@remote.example")
      .await?
      .ok_or("missing forward dest after first queue")?;
    assert_eq!(dest1.verify_outbox_id, outbox1.outbox_id);
    let looked_up1 = plane
      .find_forward_dest_by_verify_outbox(tid, outbox1.outbox_id)
      .await?
      .ok_or("expected O(1) lookup for verify_outbox_id")?;
    assert_eq!(looked_up1.dest_norm, "atomic.dest@remote.example");
    let persisted = plane
      .get_outbox(tid, outbox1.outbox_id)
      .await?
      .ok_or("missing persisted verify outbox")?;
    assert_eq!(persisted.outbox_id, outbox1.outbox_id);

    // Re-queue directly binds the new outbox_id and clears the stale reverse-lookup key atomically.
    let (_, outbox2) = queue_forward_verify_email(
      &plane,
      &QueueVerifyEmailReq {
        tenant_id: tid,
        domain_id: dom.domain_id,
        bucket_resource_id: 1,
        sender_domain: "verify-sender.example",
        recipient: "atomic.dest@remote.example",
        public_base_url: "https://mail.verify-sender.example",
        confirm_token: &c1,
        optout_token: &o1,
        hostname: "mx.verify-sender.example",
        now_ms: now_ms + 70_000,
      },
    )
    .await?;
    assert_ne!(outbox2.outbox_id, outbox1.outbox_id);
    assert!(
      plane
        .find_forward_dest_by_verify_outbox(tid, outbox1.outbox_id)
        .await?
        .is_none()
    );
    let looked_up2 = plane
      .find_forward_dest_by_verify_outbox(tid, outbox2.outbox_id)
      .await?
      .ok_or("expected O(1) lookup for rebound verify_outbox_id")?;
    assert_eq!(looked_up2.verify_outbox_id, outbox2.outbox_id);

    // Same-transaction rollback case: when create_outbox_with_id rejects for exhausted domain
    // daily send quota, verify_outbox_id stays 0 and no raw object leaks in ObjStore.
    let plane_fail = new_plane()?;
    let tid_fail = TenantId::new(15).ok_or("invalid tenant id 15")?;
    plane_fail
      .create_ip_pool(TenantId::ROOT, "default", true, true, now_ms)
      .await?;
    let (dom_fail, _) = plane_fail
      .create_domain(tid_fail, "quota-fail.example", 0, 1, now_ms)
      .await?;
    let (_, cf, of) = plane_fail
      .add_forward_dest(tid_fail, "rollback.dest@remote.example", now_ms)
      .await?;
    plane_fail
      .check_and_bump_mail_quota(
        tid_fail,
        dom_fail.domain_id,
        None,
        QuotaTrafficKind::Outbound {
          rcpt_cnt: dom_fail.daily_send_quota,
          payload_byte: 128,
        },
        now_ms,
      )
      .await?;

    let err_res = queue_forward_verify_email(
      &plane_fail,
      &QueueVerifyEmailReq {
        tenant_id: tid_fail,
        domain_id: dom_fail.domain_id,
        bucket_resource_id: 1,
        sender_domain: "quota-fail.example",
        recipient: "rollback.dest@remote.example",
        public_base_url: "https://mail.quota-fail.example",
        confirm_token: &cf,
        optout_token: &of,
        hostname: "mx.quota-fail.example",
        now_ms,
      },
    )
    .await;
    assert!(err_res.is_err());

    let dest_after_fail = plane_fail
      .get_forward_dest(tid_fail, "rollback.dest@remote.example")
      .await?
      .ok_or("missing dest after quota rollback")?;
    assert_eq!(dest_after_fail.verify_outbox_id, 0);
    assert!(plane_fail.list_outbox(tid_fail).await?.is_empty());
    assert!(
      plane_fail
        .obj()
        .list_page(&ListPageReq::prefix("", 100))
        .await?
        .item_li
        .is_empty()
    );
    Ok(())
  })
}
