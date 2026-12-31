//! Shared helpers for the engine integration tests.

use anydb_valkey_proto::{Error as ProtoError, RespDecoder};

/// Counts the complete RESP frames held in `raw`, ignoring a partial tail.
pub fn resp_frames(raw: &[u8]) -> usize {
  let mut decoder = RespDecoder::new(raw);
  let mut frames = 0;
  loop {
    match decoder.next_frame() {
      Ok(Some(_)) => frames += 1,
      Ok(None) | Err(ProtoError::Incomplete) => return frames,
      Err(err) => panic!("malformed primary reply: {err}"),
    }
  }
}
