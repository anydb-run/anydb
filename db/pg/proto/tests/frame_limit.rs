//! Pre-authentication frame caps that keep a hostile peer from growing the
//! server buffer before the password exchange.

use anydb_pg_proto::{AuthKind, FrameDecoder, MAX_UNAUTH_FRAME_LEN, ProtoError};

/// Encodes one tagged frame whose declared body length is `body_len`.
fn tagged(tag: u8, body_len: usize) -> Vec<u8> {
  let len = u32::try_from(body_len + 4).expect("frame fits");
  let mut out = Vec::with_capacity(body_len + 5);
  out.push(tag);
  out.extend_from_slice(&len.to_be_bytes());
  out.resize(body_len + 5, b'x');
  out
}

#[test]
fn unauth_frontend_frame_above_the_cap_is_rejected() {
  let mut decoder = FrameDecoder::with_default_limit();
  decoder
    .feed(&tagged(b'p', MAX_UNAUTH_FRAME_LEN + 1))
    .expect("the decoder backlog still accepts the bytes");
  let err = decoder
    .take_fe(AuthKind::SaslResponse)
    .expect_err("an oversized pre-auth frame must be rejected");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");
}

#[test]
fn unauth_backlog_above_two_caps_is_rejected() {
  let mut decoder = FrameDecoder::with_default_limit();
  let err = decoder
    .feed(&tagged(b'Q', MAX_UNAUTH_FRAME_LEN * 2))
    .expect_err("the pre-auth backlog must stay bounded");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");
}

#[test]
fn password_frame_inside_the_cap_still_decodes() {
  let mut decoder = FrameDecoder::with_default_limit();
  let body = b"secret\0";
  let len = u32::try_from(body.len() + 4).expect("frame fits");
  let mut raw = Vec::with_capacity(body.len() + 5);
  raw.push(b'p');
  raw.extend_from_slice(&len.to_be_bytes());
  raw.extend_from_slice(body);
  decoder.feed(&raw).expect("small pre-auth frame fits");
  assert!(
    decoder
      .take_fe(AuthKind::Password)
      .expect("small pre-auth frame decodes")
      .is_some()
  );
}
