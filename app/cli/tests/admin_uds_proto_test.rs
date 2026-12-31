//! Ground-truth unit tests for the binary `icode` local admin UDS wire protocol and HMAC-SHA256 signing.

use anydb_cli::command::admin_uds_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, MAX_UDS_FRAME_BYTE,
  UDS_FRAME_LEN_PREFIX_BYTE, clean_node_private_key, decode_uds_frame_len, decode_uds_payload,
  encode_uds_frame, recover_signing_message, sign_recover_request, verify_recover_signature,
};

#[test]
fn uds_wire_icode_roundtrip_and_frame_bounds() {
  let ch = AdminUdsChallenge {
    nonce: [0xA5; 16],
    ts_ms: 1_735_000_000_123,
  };
  let ch_frame = encode_uds_frame(&ch).expect("encode challenge");
  let ch_len = decode_uds_frame_len(
    ch_frame[..UDS_FRAME_LEN_PREFIX_BYTE]
      .try_into()
      .expect("len hdr"),
  )
  .expect("decode challenge len");
  assert!(
    ch_len <= 32,
    "binary challenge payload should stay compact (~26B), got {ch_len}"
  );
  assert_eq!(
    decode_uds_payload::<AdminUdsChallenge>(&ch_frame[UDS_FRAME_LEN_PREFIX_BYTE..])
      .expect("decode challenge"),
    ch
  );

  let init = AdminUdsRequest::Init {
    admin_user: String::from("root"),
    password: String::from("s3cr3t"),
    engine_mask: u64::MAX,
  };
  let init_frame = encode_uds_frame(&init).expect("encode init");
  assert_eq!(
    decode_uds_payload::<AdminUdsRequest>(&init_frame[UDS_FRAME_LEN_PREFIX_BYTE..])
      .expect("decode init"),
    init
  );

  let rec = AdminUdsRequest::RecoverRoot {
    nonce: [0x11; 16],
    ts_ms: 42,
    admin_user: String::from("root"),
    new_password: String::from("new-pass"),
    signature: [0x22; 32],
  };
  let rec_frame = encode_uds_frame(&rec).expect("encode recover");
  assert_eq!(
    decode_uds_payload::<AdminUdsRequest>(&rec_frame[UDS_FRAME_LEN_PREFIX_BYTE..])
      .expect("decode recover"),
    rec
  );

  let resp = AdminUdsResponse {
    ok: true,
    message: String::from("ok"),
    api_token: None,
  };
  let resp_frame = encode_uds_frame(&resp).expect("encode resp");
  assert_eq!(
    decode_uds_payload::<AdminUdsResponse>(&resp_frame[UDS_FRAME_LEN_PREFIX_BYTE..])
      .expect("decode resp"),
    resp
  );

  // Oversized / zero length headers and truncated / garbage payloads must fail cleanly.
  assert!(decode_uds_frame_len(0_u32.to_le_bytes()).is_err());
  assert!(
    decode_uds_frame_len(
      u32::try_from(MAX_UDS_FRAME_BYTE + 1)
        .expect("u32")
        .to_le_bytes()
    )
    .is_err()
  );
  assert!(decode_uds_payload::<AdminUdsRequest>(br#"{"op":"unknown"}"#).is_err());
}

#[test]
fn recover_signature_roundtrip_and_tamper_resistance() {
  let key = b"node-key-material-32bytes-012345";
  let nonce: [u8; 16] = [
    0xde, 0xad, 0xbe, 0xef, 0xca, 0xfe, 0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99,
  ];
  let ts = 1_735_000_000_000_u64;
  let user = "root";
  let pass = "new-strong-password";

  let mut expected_msg = b"recover-root:".to_vec();
  expected_msg.extend_from_slice(&nonce);
  expected_msg.extend_from_slice(b":1735000000000:root:new-strong-password");
  assert_eq!(
    recover_signing_message(&nonce, ts, user, pass),
    expected_msg
  );

  let sig = sign_recover_request(key, &nonce, ts, user, pass).expect("sign");
  assert!(verify_recover_signature(key, &nonce, ts, user, pass, &sig).expect("verify exact"));

  // Any field, nonce, key, or signature bit tampering must fail verification.
  let mut bad_nonce = nonce;
  bad_nonce[0] ^= 0x01;
  assert!(!verify_recover_signature(key, &bad_nonce, ts, user, pass, &sig).expect("bad nonce"));
  assert!(!verify_recover_signature(key, &nonce, ts + 1, user, pass, &sig).expect("bad ts"));
  assert!(!verify_recover_signature(key, &nonce, ts, "admin", pass, &sig).expect("bad user"));
  assert!(!verify_recover_signature(key, &nonce, ts, user, "other", &sig).expect("bad pass"));
  assert!(!verify_recover_signature(b"wrong-key", &nonce, ts, user, pass, &sig).expect("bad key"));

  let mut flipped = sig;
  flipped[0] ^= 0x80;
  assert!(!verify_recover_signature(key, &nonce, ts, user, pass, &flipped).expect("flipped"));

  let sign_err =
    sign_recover_request(b"", &nonce, ts, user, pass).expect_err("empty key must fail signing");
  assert!(
    sign_err
      .to_string()
      .contains("node private key must not be empty"),
    "unexpected sign error: {sign_err}"
  );
  let verify_err = verify_recover_signature(b"", &nonce, ts, user, pass, &sig)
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
    let nonce = [0xab_u8; 16];
    let user = "root-admin";
    let pass = "p@ss:with:colons";
    let sig = sign_recover_request(key, &nonce, ts, user, pass).expect("sign boundary ts");
    assert!(
      verify_recover_signature(key, &nonce, ts, user, pass, &sig).expect("verify boundary ts")
    );
    let msg = recover_signing_message(&nonce, ts, user, pass);
    assert!(msg.starts_with(b"recover-root:"));
  }
}
