//! `PgCodec` frame header bounds and wire-length clamping.

use anydb_net::{Error as AnydbNetError, FrameCodec};
use anydb_pg_net::{FRAME_HEADER_LEN, LEN_FIELD_LEN, MAX_PG_FRAME_LEN, PgCodec, StreamCfg};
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

#[test]
fn stream_cfg_clamps_max_frame_to_wire_field_ceiling() {
  assert_eq!(MAX_PG_FRAME_LEN, u32::MAX as usize - LEN_FIELD_LEN);
  let huge = StreamCfg {
    read_chunk: 0,
    flush_threshold: 0,
    max_frame: usize::MAX,
    idle_timeout: None,
  }
  .normalized();
  assert_eq!(huge.read_chunk, 1);
  assert_eq!(huge.flush_threshold, 1);
  assert_eq!(huge.max_frame, MAX_PG_FRAME_LEN);

  let tiny = StreamCfg {
    max_frame: 0,
    ..StreamCfg::default()
  }
  .normalized();
  assert_eq!(tiny.max_frame, FRAME_HEADER_LEN);
}
