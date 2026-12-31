//! `PgCodec` frame header bounds and wire-length clamping.

use anydb_net::{Error as AnydbNetError, FrameCodec};
use anydb_pg_net::{FRAME_HEADER_LEN, PgCodec};
use hio_conn::FRAME_HEAD_MAX;

#[test]
fn codec_parse_counts_the_type_byte_without_overflow() {
  assert!(matches!(
    PgCodec::parse(&[b'Q', 0xff, 0xff, 0xff, 0xff], 1 << 20),
    Err(AnydbNetError::FrameTooLarge { limit, .. }) if limit == 1 << 20
  ));
}

#[test]
fn codec_encode_clamps_a_body_length_that_exceeds_the_wire_field() {
  let mut head = [0_u8; FRAME_HEAD_MAX];
  PgCodec::encode(b'Q', usize::MAX, &mut head);
  assert_eq!(head[0], b'Q');
  assert_eq!(&head[1..FRAME_HEADER_LEN], &u32::MAX.to_be_bytes());
}
