//! Ground-truth unit tests for the local admin UDS wire protocol and HMAC-SHA256 signing.

use anydb_cli::command::admin_uds_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, clean_node_private_key,
  recover_signing_message, sign_recover_request, verify_recover_signature,
};

#[test]
fn uds_wire_json_roundtrip_and_op_tags() {
  let ch = AdminUdsChallenge {
    nonce_hex: String::from("0123456789abcdef"),
    ts_ms: 1_735_000_000_123,
  };
  let ch_json = sonic_rs::to_string(&ch).expect("encode challenge");
  assert_eq!(
    sonic_rs::from_str::<AdminUdsChallenge>(&ch_json).expect("decode challenge"),
    ch
  );

  let init = AdminUdsRequest::Init {
    admin_user: String::from("root"),
    password: String::from("s3cr3t"),
    engine_mask: u64::MAX,
  };
  let init_json = sonic_rs::to_string(&init).expect("encode init");
  assert!(
    init_json.contains(r#""op":"init""#),
    "unexpected json: {init_json}"
  );
  assert_eq!(
    sonic_rs::from_str::<AdminUdsRequest>(&init_json).expect("decode init"),
    init
  );

  let rec = AdminUdsRequest::RecoverRoot {
    nonce_hex: String::from("aabbcc"),
    ts_ms: 42,
    admin_user: String::from("root"),
    new_password: String::from("new-pass"),
    signature_hex: String::from("deadbeef"),
  };
  let rec_json = sonic_rs::to_string(&rec).expect("encode recover");
  assert!(
    rec_json.contains(r#""op":"recover-root""#),
    "unexpected json: {rec_json}"
  );
  assert_eq!(
    sonic_rs::from_str::<AdminUdsRequest>(&rec_json).expect("decode recover"),
    rec
  );

  let resp = AdminUdsResponse {
    ok: true,
    message: String::from("ok"),
  };
  let resp_json = sonic_rs::to_string(&resp).expect("encode resp");
  assert_eq!(
    sonic_rs::from_str::<AdminUdsResponse>(&resp_json).expect("decode resp"),
    resp
  );

  let op_err = sonic_rs::from_str::<AdminUdsRequest>(r#"{"op":"unknown"}"#)
    .expect_err("unknown op must fail deserialization");
  assert!(
    op_err.to_string().contains("unknown variant"),
    "unexpected op decode error: {op_err}"
  );
}

#[test]
fn recover_signature_roundtrip_case_whitespace_and_tamper_resistance() {
  let key = b"node-key-material-32bytes-012345";
  let nonce = "deadbeefcafe00112233445566778899";
  let ts = 1_735_000_000_000_u64;
  let user = "root";
  let pass = "new-strong-password";

  assert_eq!(
    recover_signing_message(nonce, ts, user, pass),
    b"recover-root:deadbeefcafe00112233445566778899:1735000000000:root:new-strong-password"
  );

  let sig = sign_recover_request(key, nonce, ts, user, pass).expect("sign");
  assert_eq!(sig.len(), 64);
  assert!(sig.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));

  assert!(verify_recover_signature(key, nonce, ts, user, pass, &sig).expect("verify exact"));
  let upper_padded = format!("  {}\n", sig.to_ascii_uppercase());
  assert!(
    verify_recover_signature(key, nonce, ts, user, pass, &upper_padded)
      .expect("verify upper+trimmed")
  );

  // Any field or key tampering must fail verification.
  assert!(!verify_recover_signature(key, "deadbeef", ts, user, pass, &sig).expect("bad nonce"));
  assert!(!verify_recover_signature(key, nonce, ts + 1, user, pass, &sig).expect("bad ts"));
  assert!(!verify_recover_signature(key, nonce, ts, "admin", pass, &sig).expect("bad user"));
  assert!(!verify_recover_signature(key, nonce, ts, user, "other", &sig).expect("bad pass"));
  assert!(!verify_recover_signature(b"wrong-key", nonce, ts, user, pass, &sig).expect("bad key"));

  // Flip one hex nibble in signature -> must verify false.
  let mut flipped = sig.clone().into_bytes();
  flipped[0] = if flipped[0] == b'0' { b'1' } else { b'0' };
  let flipped_str = String::from_utf8(flipped).expect("utf8");
  assert!(!verify_recover_signature(key, nonce, ts, user, pass, &flipped_str).expect("flipped"));

  // Malformed or empty signatures return Ok(false); empty keys return Err.
  for bad_sig in ["", "   \n", "abc", "zz", &sig[..62]] {
    assert!(!verify_recover_signature(key, nonce, ts, user, pass, bad_sig).expect("malformed sig"));
  }
  let sign_err =
    sign_recover_request(b"", nonce, ts, user, pass).expect_err("empty key must fail signing");
  assert!(
    sign_err
      .to_string()
      .contains("node private key must not be empty"),
    "unexpected sign error: {sign_err}"
  );
  let verify_err = verify_recover_signature(b"", nonce, ts, user, pass, &sig)
    .expect_err("empty key must fail verification");
  assert!(
    verify_err
      .to_string()
      .contains("node private key must not be empty"),
    "unexpected verify error: {verify_err}"
  );
}

#[test]
fn clean_node_private_key_trims_utf8_and_preserves_binary() {
  assert_eq!(
    clean_node_private_key(b"  secret-key\n\t ".to_vec()),
    Some(b"secret-key".to_vec())
  );
  assert_eq!(
    clean_node_private_key(b"already-trimmed".to_vec()),
    Some(b"already-trimmed".to_vec())
  );
  assert_eq!(clean_node_private_key(Vec::new()), None);
  assert_eq!(clean_node_private_key(b" \r\n\t ".to_vec()), None);

  let binary = vec![0xff, 0x00, 0x20, 0xfe];
  assert_eq!(clean_node_private_key(binary.clone()), Some(binary));
}

#[test]
fn recover_signature_matches_canonical_message_at_timestamp_bounds() {
  let key = b"node-key-boundary-test";
  for ts in [0_u64, 1, 999_999_999_999, u64::MAX] {
    let nonce = "abcdef0123456789";
    let user = "root-admin";
    let pass = "p@ss:with:colons";
    let sig = sign_recover_request(key, nonce, ts, user, pass).expect("sign boundary ts");
    assert!(
      verify_recover_signature(key, nonce, ts, user, pass, &sig).expect("verify boundary ts")
    );
    assert!(
      recover_signing_message(nonce, ts, user, pass)
        .starts_with(format!("recover-root:{nonce}:{ts}:").as_bytes())
    );
  }
}
