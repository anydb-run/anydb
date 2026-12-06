//! Frame encoding, framing helpers and the read-ahead frame parser.

use std::mem;

use hio::buf::{AsyncReadRent, IoBufMutExt, LocalBuf, LocalBufMut};

use super::{
  FLAG_PADDED, FLAG_PRIORITY, FRAME_DATA, FRAME_HEAD_LEN, FRAME_SETTING, FRAME_WINDOW_UPDATE,
  MAX_FRAME_LEN, MAX_FRAME_SIZE, MAX_STREAM_ID, MIN_READ, READ_AHEAD,
};
use crate::error::GrpcError;

/// One decoded frame.
pub(super) struct Frame {
  pub(super) kind: u8,
  pub(super) flag: u8,
  pub(super) id: u32,
  pub(super) payload: LocalBuf,
}

/// Builds one complete frame.
///
/// Frames that fit a [`LocalBuf`] inline payload stay on the stack, which keeps
/// the 9-byte DATA header and the small control frames allocation free.
pub(super) fn frame_buf(kind: u8, flag: u8, id: u32, payload: &[u8]) -> LocalBuf {
  let total = FRAME_HEAD_LEN + payload.len();
  debug_assert!(payload.len() <= MAX_FRAME_LEN);
  if total <= LocalBuf::INLINE_CAP {
    let mut inline = [0u8; LocalBuf::INLINE_CAP];
    fill_frame_head(&mut inline, payload.len(), kind, flag, id);
    inline[FRAME_HEAD_LEN..total].copy_from_slice(payload);
    LocalBuf::copy_from_slice(&inline[..total])
  } else {
    let mut dst = LocalBufMut::with_shared_cap(total);
    put_frame_head(&mut dst, payload.len(), kind, flag, id);
    dst.put_slice(payload);
    dst.freeze()
  }
}

/// Builds a frame header whose payload is queued separately.
pub(super) fn head_frame(len: usize, kind: u8, flag: u8, id: u32) -> LocalBuf {
  let mut inline = [0u8; FRAME_HEAD_LEN];
  fill_frame_head(&mut inline, len, kind, flag, id);
  LocalBuf::copy_from_slice(&inline)
}

/// Builds a `DATA` header whose payload is queued separately.
pub(super) fn data_head(len: usize, flag: u8, id: u32) -> LocalBuf {
  head_frame(len, FRAME_DATA, flag, id)
}

/// Builds a `WINDOW_UPDATE` frame.
pub(super) fn window_frame(id: u32, inc: usize) -> LocalBuf {
  frame_buf(
    FRAME_WINDOW_UPDATE,
    0,
    id,
    &(inc as u32).min(super::MAX_WINDOW_INC).to_be_bytes(),
  )
}

/// Builds the `GOAWAY` payload.
pub(super) fn goaway_payload(last_id: u32, code: u32) -> [u8; 8] {
  let mut out = [0u8; 8];
  out[..4].copy_from_slice(&(last_id & MAX_STREAM_ID).to_be_bytes());
  out[4..].copy_from_slice(&code.to_be_bytes());
  out
}

/// Writes a nine-byte frame header into `head`.
fn fill_frame_head(head: &mut [u8], len: usize, kind: u8, flag: u8, id: u32) {
  debug_assert!(head.len() >= FRAME_HEAD_LEN);
  debug_assert!(len <= MAX_FRAME_LEN);
  head[0] = (len >> 16) as u8;
  head[1] = (len >> 8) as u8;
  head[2] = len as u8;
  head[3] = kind;
  head[4] = flag;
  head[5..FRAME_HEAD_LEN].copy_from_slice(&(id & MAX_STREAM_ID).to_be_bytes());
}

/// Appends a nine-byte frame header.
fn put_frame_head(dst: &mut LocalBufMut, len: usize, kind: u8, flag: u8, id: u32) {
  let mut head = [0u8; FRAME_HEAD_LEN];
  fill_frame_head(&mut head, len, kind, flag, id);
  dst.put_slice(&head);
}

/// Builds a `SETTINGS` frame.
pub(super) fn setting_frame(pair_li: &[(u16, u32)]) -> LocalBuf {
  let mut dst = LocalBufMut::with_shared_cap(FRAME_HEAD_LEN + pair_li.len() * 6);
  put_frame_head(&mut dst, pair_li.len() * 6, FRAME_SETTING, 0, 0);
  for &(key, val) in pair_li {
    dst.put_slice(&key.to_be_bytes());
    dst.put_slice(&val.to_be_bytes());
  }
  dst.freeze()
}

/// Payload bytes after padding, or the protocol error code.
pub(super) fn data_body(frame: Frame) -> Result<LocalBuf, u32> {
  if frame.flag & FLAG_PADDED == 0 {
    return Ok(frame.payload);
  }
  let raw = frame.payload.as_slice();
  let Some(&pad) = raw.first() else {
    return Err(super::CODE_PROTOCOL);
  };
  let pad = usize::from(pad);
  if pad >= raw.len() {
    return Err(super::CODE_PROTOCOL);
  }
  Ok(frame.payload.slice(1..raw.len() - pad))
}

/// Header block payload after padding and a priority block.
pub(super) fn strip_head_padding(frame: &Frame) -> Result<LocalBuf, u32> {
  let raw = frame.payload.as_slice();
  let mut start = 0usize;
  let mut end = raw.len();
  if frame.flag & FLAG_PADDED != 0 {
    let Some(&pad) = raw.first() else {
      return Err(super::CODE_PROTOCOL);
    };
    let pad = usize::from(pad);
    if pad >= raw.len() {
      return Err(super::CODE_PROTOCOL);
    }
    start = 1;
    end = raw.len() - pad;
  }
  if frame.flag & FLAG_PRIORITY != 0 {
    if start + 5 > end {
      return Err(super::CODE_PROTOCOL);
    }
    start += 5;
  }
  Ok(frame.payload.slice(start..end))
}

/// Read-ahead frame reader.
pub(super) struct FrameReader {
  buf: LocalBufMut,
}

impl FrameReader {
  /// Creates an empty reader.
  #[inline]
  pub(super) fn new() -> Self {
    Self {
      buf: LocalBufMut::new(),
    }
  }

  /// Drops an oversized idle buffer so a burst does not pin memory forever.
  fn shrink_idle(&mut self) {
    if self.buf.is_empty() && self.buf.cap() > READ_AHEAD * 2 {
      self.buf = LocalBufMut::new();
    }
  }
}

/// Reads one frame, returning `None` on a clean end of input.
pub(super) async fn read_frame<Rx: AsyncReadRent>(
  rx: &mut Rx,
  fr: &mut FrameReader,
) -> Result<Option<Frame>, GrpcError> {
  loop {
    if fr.buf.len() >= FRAME_HEAD_LEN {
      let mut head = [0u8; FRAME_HEAD_LEN];
      head.copy_from_slice(&fr.buf.as_slice()[..FRAME_HEAD_LEN]);
      let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
      if len > MAX_FRAME_SIZE {
        return Err(GrpcError::Protocol(
          "frame exceeds the advertised maximum size",
        ));
      }
      let total = FRAME_HEAD_LEN + len;
      if fr.buf.len() >= total {
        let kind = head[3];
        let flag = head[4];
        let id = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & MAX_STREAM_ID;
        let frozen = fr.buf.split_to_frozen(total);
        fr.shrink_idle();
        let payload = frozen.slice(FRAME_HEAD_LEN..);
        return Ok(Some(Frame {
          kind,
          flag,
          id,
          payload,
        }));
      }
      if fr.buf.cap() < total {
        fr.buf.reserve(total - fr.buf.len());
      }
    }
    if fr.buf.remaining_mut() < MIN_READ {
      let spare = fr.buf.remaining_mut();
      fr.buf.reserve(READ_AHEAD.saturating_sub(spare));
    }
    let len = fr.buf.len();
    let cap = fr.buf.cap();
    let buf = mem::take(&mut fr.buf);
    let (res, view) = rx.read(buf.slice_mut(len..cap)).await;
    fr.buf = view.into_inner();
    match res {
      Ok(0) => {
        return if fr.buf.is_empty() {
          Ok(None)
        } else {
          Err(GrpcError::Protocol("connection closed inside a frame"))
        };
      }
      Ok(_) => {}
      Err(err) => return Err(GrpcError::Io(err)),
    }
  }
}
