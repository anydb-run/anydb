//! Unit tests for the shared local admin UDS protocol helpers.

use core::array::from_fn;

use anydb_admin_proto::{
  ADMIN_CHALLENGE_NONCE_LEN, AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse,
  MAX_UDS_FRAME_BYTE, UDS_FRAME_LEN_PREFIX_BYTE, clean_node_private_key, current_epoch_ms,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame, recover_signing_message,
  sign_recover_request, verify_recover_signature,
};

#[test]
fn clean_node_private_key_trims_text_and_keeps_binary() {
  assert_eq!(
    clean_node_private_key(b"  key\n\t".to_vec()),
    Some(b"key".to_vec())
  );
  let raw = vec![0, 0xff, 0x20];
  assert_eq!(clean_node_private_key(raw.clone()), Some(raw));
  assert_eq!(clean_node_private_key(b" \n\t".to_vec()), None);
}

#[test]
fn recover_request_signature_detects_tampering() {
  let node_key = b"test-node-key-material";
  let nonce = [0x5a; ADMIN_CHALLENGE_NONCE_LEN];
  let ts_ms = 1_735_000_000_123;
  let signature = sign_recover_request(node_key, &nonce, ts_ms, "root", "new-pass").expect("sign");
  assert!(
    verify_recover_signature(node_key, &nonce, ts_ms, "root", "new-pass", &signature)
      .expect("verify")
  );
  assert!(
    !verify_recover_signature(node_key, &nonce, ts_ms + 1, "root", "new-pass", &signature)
      .expect("verify")
  );
  assert!(sign_recover_request(&[], &nonce, ts_ms, "root", "new-pass").is_err());
}

#[test]
fn signing_message_and_epoch_ms_are_stable() {
  let nonce = [0x11; ADMIN_CHALLENGE_NONCE_LEN];
  let message = recover_signing_message(&nonce, 42, "root", "pw");
  assert!(message.starts_with(b"recover-root:"));
  assert!(message.ends_with(b":42:root:pw"));
  assert!(current_epoch_ms().expect("epoch") > 0);
}

#[test]
fn uds_frames_use_u32_le_prefix_compact_icode_and_reject_trailing_bytes() {
  let challenge = AdminUdsChallenge {
    nonce: [0xA5; ADMIN_CHALLENGE_NONCE_LEN],
    ts_ms: 1_735_000_000_123,
  };
  let frame = encode_uds_frame(&challenge).expect("encode challenge");
  let hdr: [u8; UDS_FRAME_LEN_PREFIX_BYTE] = frame[..UDS_FRAME_LEN_PREFIX_BYTE]
    .try_into()
    .expect("challenge header");
  let payload_len = decode_uds_frame_len(hdr).expect("challenge payload len");
  assert_eq!(hdr, u32::try_from(payload_len).expect("u32").to_le_bytes());
  assert_eq!(payload_len, frame.len() - UDS_FRAME_LEN_PREFIX_BYTE);
  assert!(
    payload_len > 0 && payload_len <= 26,
    "compact icode challenge payload must stay bounded and non-empty, got {payload_len}"
  );
  let body = &frame[UDS_FRAME_LEN_PREFIX_BYTE..];
  assert_eq!(
    decode_uds_payload::<AdminUdsChallenge>(body).expect("decode challenge"),
    challenge
  );

  let recover = AdminUdsRequest::RecoverRoot {
    nonce: [0x11; ADMIN_CHALLENGE_NONCE_LEN],
    ts_ms: 42,
    admin_user: String::from("root"),
    new_password: String::from("new-pass"),
    signature: [0x22; 32],
  };
  let recover_frame = encode_uds_frame(&recover).expect("encode recover");
  let recover_body = &recover_frame[UDS_FRAME_LEN_PREFIX_BYTE..];
  assert_eq!(
    decode_uds_payload::<AdminUdsRequest>(recover_body).expect("decode recover"),
    recover
  );

  // Trailing bytes and legacy JSON text must fail strict icode decoding.
  let mut trailing = body.to_vec();
  trailing.push(0);
  assert!(decode_uds_payload::<AdminUdsChallenge>(&trailing).is_err());
  assert!(
    decode_uds_payload::<AdminUdsChallenge>(b"{\"nonce_hex\":\"aa\",\"ts_ms\":1}\n").is_err()
  );
  assert!(decode_uds_frame_len(0_u32.to_le_bytes()).is_err());
  assert!(
    decode_uds_frame_len(
      u32::try_from(MAX_UDS_FRAME_BYTE + 1)
        .expect("u32")
        .to_le_bytes()
    )
    .is_err()
  );
  let oversized = AdminUdsResponse {
    ok: true,
    message: "a".repeat(MAX_UDS_FRAME_BYTE),
    api_token: None,
  };
  assert!(encode_uds_frame(&oversized).is_err());
}

#[test]
fn uds_challenge_roundtrips_non_repeating_nonce_bytes() {
  let nonce: [u8; ADMIN_CHALLENGE_NONCE_LEN] =
    from_fn(|i| u8::try_from(i * 15 + 3).expect("nonce byte fits u8"));
  let challenge = AdminUdsChallenge {
    nonce,
    ts_ms: u64::MAX / 3,
  };
  let frame = encode_uds_frame(&challenge).expect("encode challenge");
  let body = &frame[UDS_FRAME_LEN_PREFIX_BYTE..];
  assert_eq!(
    decode_uds_payload::<AdminUdsChallenge>(body).expect("decode challenge"),
    challenge
  );
}
