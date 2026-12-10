//! Reply writer nesting limit, symmetric with the decoder cap.

use anydb_valkey_proto::{Error, MAX_DEPTH, RespFrame, RespVersion, put_reply_frame};
use hio_buf::LocalBufMut;

fn array_chain(level_cnt: usize) -> RespFrame<'static> {
  let mut frame = RespFrame::Simple(b"leaf");
  for _ in 0..level_cnt {
    frame = RespFrame::Array(Some(vec![frame]));
  }
  frame
}

fn map_chain(level_cnt: usize) -> RespFrame<'static> {
  let mut frame = RespFrame::Simple(b"leaf");
  for _ in 0..level_cnt {
    frame = RespFrame::Map(Some(vec![(RespFrame::Simple(b"key"), frame)]));
  }
  frame
}

#[test]
fn array_nesting_at_the_limit_is_written() {
  let mut out = LocalBufMut::new();
  put_reply_frame(&mut out, &array_chain(MAX_DEPTH), RespVersion::Resp2).unwrap();
  assert!(!out.as_slice().is_empty());
}

#[test]
fn array_nesting_beyond_the_limit_is_rejected() {
  let mut out = LocalBufMut::new();
  assert!(matches!(
    put_reply_frame(&mut out, &array_chain(MAX_DEPTH + 1), RespVersion::Resp2),
    Err(Error::Depth)
  ));
}

#[test]
fn map_nesting_beyond_the_limit_is_rejected() {
  let mut out = LocalBufMut::new();
  assert!(matches!(
    put_reply_frame(&mut out, &map_chain(MAX_DEPTH + 1), RespVersion::Resp3),
    Err(Error::Depth)
  ));
}

#[test]
fn push_nesting_beyond_the_limit_is_rejected() {
  let mut frame = RespFrame::Simple(b"leaf");
  for _ in 0..=MAX_DEPTH {
    frame = RespFrame::Push(vec![frame]);
  }
  let mut out = LocalBufMut::new();
  assert!(matches!(
    put_reply_frame(&mut out, &frame, RespVersion::Resp3),
    Err(Error::Depth)
  ));
}
