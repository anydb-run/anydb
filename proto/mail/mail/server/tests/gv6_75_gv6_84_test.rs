//! Regression tests for GV6_75 (typed WorkerRejected + no text sniffing)
//! and GV6_84 (CSPRNG Message-ID/boundary independent of confirm_token).

use anydb_mail_core::MailPlane;
use anydb_mail_server::{
  Error, MailServer, MailServerConfig, VerifyEmailBuildReq, build_forward_verify_email,
};
use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use hio_smtp::{EnhancedCode, SmtpDeliverSpi};

mod support;
use support::TestNoopEmitter;

#[test]
fn gv6_75_worker_rejected_preserves_structured_enhanced_code_and_no_text_sniffing() {
  let plane = MailPlane::new(MemKvStore::new(), MemObjStore::new()).expect("plane");
  let srv = MailServer::try_with_parts(plane, MailServerConfig::default(), TestNoopEmitter)
    .expect("server");

  // Worker reason starting with "5." (e.g. "5.0 items blocked") must not suppress 5.7.1.
  let worker_err = Error::WorkerRejected {
    enhanced_code: EnhancedCode::POLICY_DENIED,
    reason: String::from("5.0 items blocked"),
  };
  let (code, msg) = SmtpDeliverSpi::map_deliver_err(&srv, &worker_err);
  assert_eq!(code, 550);
  assert_eq!(msg, "5.7.1 5.0 items blocked");

  // Internal/event error text containing "500" or "permission denied" must remain transient 451 4.3.0.
  let transient_err = Error::Event(String::from("500 permission denied quota exceeded"));
  let (t_code, t_msg) = SmtpDeliverSpi::map_deliver_err(&srv, &transient_err);
  assert_eq!(t_code, 451);
  assert!(t_msg.starts_with("4.3.0 "));
}

fn extract_header_line<'a>(raw_eml: &'a str, prefix: &str) -> &'a str {
  raw_eml
    .split("\r\n")
    .find(|line| line.starts_with(prefix))
    .expect("header line present")
}

#[test]
fn gv6_84_verify_email_message_id_and_boundary_are_csprng_independent_of_confirm_token() {
  let confirm_token = [0x42_u8; 32];
  let optout_token = [0x99_u8; 32];
  let token_hash_hex = format!("{:016x}", ihash::hash64(&confirm_token));

  let req = VerifyEmailBuildReq {
    sender_domain: "verify-sender.example",
    recipient: "alice@dest.example",
    public_base_url: "https://mail.verify-sender.example",
    confirm_token: &confirm_token,
    optout_token: &optout_token,
    hostname: "mx.verify-sender.example",
    now_ms: 1_700_000_000_000,
  };
  let b1 = build_forward_verify_email(&req).expect("build 1");
  let b2 = build_forward_verify_email(&req).expect("build 2");

  let eml1 = String::from_utf8(b1.raw_eml).expect("utf8 1");
  let eml2 = String::from_utf8(b2.raw_eml).expect("utf8 2");

  let mid1 = extract_header_line(&eml1, "Message-ID:");
  let mid2 = extract_header_line(&eml2, "Message-ID:");
  assert_ne!(mid1, mid2);
  assert!(!mid1.contains(&token_hash_hex));
  assert!(!mid2.contains(&token_hash_hex));

  let ct1 = extract_header_line(&eml1, "Content-Type:");
  let ct2 = extract_header_line(&eml2, "Content-Type:");
  assert_ne!(ct1, ct2);
  assert!(!ct1.contains(&token_hash_hex));
  assert!(!ct2.contains(&token_hash_hex));
}
