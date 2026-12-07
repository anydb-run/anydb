//! Pre-authentication frame caps that keep a hostile peer from growing the
//! server buffer before the password exchange, and the larger authenticated
//! limit that applies afterwards.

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
  decoder.limit_unauth();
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
  decoder.limit_unauth();
  let err = decoder
    .feed(&tagged(b'Q', MAX_UNAUTH_FRAME_LEN * 2))
    .expect_err("the pre-auth backlog must stay bounded");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");
}

#[test]
fn password_frame_inside_the_cap_still_decodes() {
  let mut decoder = FrameDecoder::with_default_limit();
  decoder.limit_unauth();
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

#[test]
fn authenticated_frame_above_the_unauth_cap_decodes() {
  let body_len = 48 * 1024;
  let mut decoder = FrameDecoder::with_default_limit();
  decoder
    .feed(&tagged(b'D', body_len))
    .expect("the authenticated backlog accepts a 48 KiB frame");
  let frame = decoder
    .take_frame()
    .expect("an authenticated frame decodes")
    .expect("the frame is complete");
  assert_eq!(frame.len(), body_len + 5);
  assert_eq!(frame.first(), Some(&b'D'));
  assert!(decoder.is_empty());
}

#[test]
fn mark_authenticated_lifts_the_unauth_cap() {
  let mut decoder = FrameDecoder::with_default_limit();
  decoder.limit_unauth();
  let raw = tagged(b'p', MAX_UNAUTH_FRAME_LEN + 1);
  decoder
    .feed(&raw)
    .expect("the pre-auth backlog accepts a single frame");
  let err = decoder
    .take_frame()
    .expect_err("pre-auth frames stay capped");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");

  decoder.mark_authenticated();
  let frame = decoder
    .take_frame()
    .expect("the cap is lifted after authentication")
    .expect("the buffered frame is complete");
  assert_eq!(frame.len(), raw.len());
}

#[test]
fn explicit_limit_is_respected() {
  let mut decoder = FrameDecoder::new(1024);
  decoder
    .feed(&tagged(b'D', 1500))
    .expect("the backlog accepts up to twice the explicit limit");
  let err = decoder
    .take_frame()
    .expect_err("the explicit limit rejects an oversized frame");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");

  let mut decoder = FrameDecoder::new(1024);
  let err = decoder
    .feed(&tagged(b'D', 4096))
    .expect_err("the backlog cap follows the explicit limit");
  assert!(matches!(err, ProtoError::LengthLimit { .. }), "{err:?}");
}
