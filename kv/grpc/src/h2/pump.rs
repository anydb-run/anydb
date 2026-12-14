//! Reader and writer pumps owning the two halves of one connection.

use std::{mem, rc::Rc};

use frame::FrameReader;
use hio::{
  ErrorKind,
  buf::{AsyncReadRent, AsyncWriteRent, AsyncWriteRentVec, LocalBuf, LocalBufMut, WriteRentExt},
  http::h2::{
    frame::{self, frame_buf, setting_frame},
    hpack::HpackDecoder,
  },
};

use super::{
  CODE_COMPRESSION, CODE_FLOW, CODE_FRAME_SIZE, CODE_NO_ERROR, CODE_PROTOCOL, CODE_STREAM_CLOSED,
  EndStatus, FLAG_ACK, FLAG_END_HEADER, FLAG_END_STREAM, FLAG_PRIORITY, FRAME_CONTINUATION,
  FRAME_DATA, FRAME_GOAWAY, FRAME_HEADER, FRAME_PING, FRAME_PRIORITY, FRAME_PUSH_PROMISE,
  FRAME_RST_STREAM, FRAME_SETTING, FRAME_WINDOW_UPDATE, H2Event, MAX_FRAME_SIZE, MAX_STREAM_ID,
  MAX_WINDOW_INC, PREFACE, SETTING_ENABLE_PUSH, SETTING_HEADER_TABLE, SETTING_INITIAL_WINDOW,
  SETTING_MAX_FRAME, SETTING_MAX_STREAM, WRITE_BATCH_BYTE_CNT, WRITE_BATCH_CNT, conn::H2Shared,
  gate_bump, gate_wait, proto::finish_head, window_frame,
};

/// A header block still waiting for its `CONTINUATION` frames.
struct PendingHead {
  id: u32,
  acc: LocalBufMut,
  end_stream: bool,
  frag: usize,
}

/// Drains up to one write batch from the outbound queue.
fn take_batch(shared: &H2Shared, mut batch: Vec<LocalBuf>) -> Vec<LocalBuf> {
  let mut queue = shared.out.borrow_mut();
  batch.clear();
  let mut byte_cnt = 0usize;
  while batch.len() < WRITE_BATCH_CNT && byte_cnt < WRITE_BATCH_BYTE_CNT {
    let Some(chunk) = queue.pop_front() else {
      break;
    };
    byte_cnt += chunk.len();
    batch.push(chunk);
  }
  batch
}

/// Replays an untouched batch one frame at a time for a backend without
/// scatter-gather support.
async fn write_one_by_one<Tx: AsyncWriteRent>(
  tx: &mut Tx,
  chunk_li: Vec<LocalBuf>,
) -> hio::IoResult<()> {
  for chunk in chunk_li {
    let (res, _back) = tx.write_all(chunk).await;
    res?;
  }
  Ok(())
}

/// Writer task: preface, then batched vectored writes of queued frames.
pub(super) async fn write_pump<Tx: AsyncWriteRentVec>(
  mut tx: Tx,
  shared: Rc<H2Shared>,
  cfg: super::H2Cfg,
) {
  let mut preface = LocalBufMut::with_shared_cap(256);
  preface.put_slice(PREFACE);
  preface.put_slice(
    setting_frame(&[
      (SETTING_HEADER_TABLE, 0),
      (SETTING_ENABLE_PUSH, 0),
      (SETTING_INITIAL_WINDOW, cfg.initial_window),
    ])
    .as_slice(),
  );
  let inc = super::conn_initial_win(cfg)
    .saturating_sub(65_535)
    .min(MAX_WINDOW_INC) as usize;
  if inc > 0 {
    preface.put_slice(window_frame(0, inc).as_slice());
  }
  let (res, _back) = tx.write_all(preface.freeze()).await;
  if res.is_err() {
    shared.fail_all();
    return;
  }
  let mut spare = Vec::new();
  loop {
    let batch = take_batch(&shared, mem::take(&mut spare));
    if batch.is_empty() {
      spare = batch;
      if !shared.live.get() {
        break;
      }
      gate_wait(&shared.write_gate).await;
      continue;
    }
    let (res, accepted, back) = tx.write_vec_all(batch).await;
    if let Err(err) = res {
      if err.kind() == ErrorKind::Unsupported && accepted == 0 {
        if write_one_by_one(&mut tx, back).await.is_err() {
          shared.fail_all();
          return;
        }
        spare.clear();
        continue;
      }
      shared.fail_all();
      return;
    }
    spare = back;
  }
  let _ = tx.flush().await;
  let _ = tx.shutdown().await;
}

/// Decodes a complete header block and routes it, keeping the HPACK table in
/// sync even when the stream was already removed.
fn deliver_head(
  shared: &H2Shared,
  decoder: &mut HpackDecoder,
  cfg: super::H2Cfg,
  id: u32,
  block: &LocalBuf,
  end_stream: bool,
) -> Result<(), u32> {
  let decoded = decoder
    .decode_buf(block, cfg.max_header_block, super::MAX_HEADER_FIELD_CNT)
    .map_err(|_| CODE_COMPRESSION)?;
  if decoded.oversize || decoded.field_cnt_over {
    return Err(CODE_PROTOCOL);
  }
  let ended = shared
    .state
    .borrow()
    .stream_map
    .get(&id)
    .is_none_or(|slot| slot.ended);
  if ended {
    // The block must still be decoded before the reset, otherwise the
    // connection-scoped HPACK dynamic table drifts out of sync and every later
    // header block on this connection fails to decode.
    shared.cancel(id, CODE_STREAM_CLOSED);
    shared.push_event(id, H2Event::Reset(CODE_STREAM_CLOSED));
    return Ok(());
  }
  finish_head(shared, id, decoded.field_li.into_vec(), end_stream)
}

/// Reader task: validates frames and routes them to their streams.
pub(super) async fn read_pump<Rx: AsyncReadRent>(
  mut rx: Rx,
  shared: Rc<H2Shared>,
  cfg: super::H2Cfg,
) {
  let mut decoder = HpackDecoder::new();
  let mut fr = FrameReader::new();
  let mut pending_head: Option<PendingHead> = None;
  let max_head_frag = (cfg.max_header_block / MAX_FRAME_SIZE) + 4;
  loop {
    if !shared.live.get() {
      return;
    }
    let frame = match frame::read_frame(&mut rx, &mut fr).await {
      Ok(Some(frame)) => frame,
      Ok(None) | Err(_) => {
        shared.fail_all();
        return;
      }
    };
    // `write_pump::fail_all` may have stopped the connection while this frame
    // was in flight; exiting now avoids queueing events no one will consume.
    if !shared.live.get() {
      return;
    }
    if pending_head.is_some() && frame.kind != FRAME_CONTINUATION {
      shared.fail_with(CODE_PROTOCOL);
      return;
    }
    match frame.kind {
      FRAME_SETTING => {
        if frame.id != 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        if frame.flag & FLAG_ACK != 0 {
          if !frame.payload.is_empty() {
            shared.fail_with(CODE_FRAME_SIZE);
            return;
          }
          continue;
        }
        if frame.payload.len() % 6 != 0 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
        let mut fail = None;
        let mut pos = 0;
        while pos + 6 <= frame.payload.len() {
          let raw = frame.payload.as_slice();
          let key = u16::from_be_bytes([raw[pos], raw[pos + 1]]);
          let val = u32::from_be_bytes([raw[pos + 2], raw[pos + 3], raw[pos + 4], raw[pos + 5]]);
          pos += 6;
          match key {
            SETTING_HEADER_TABLE => {
              // `HpackEncoder` clamps the advertised ceiling to its own hard
              // maximum, so a peer cannot grow the table without bound.
              shared.enc.borrow_mut().set_max_size(val as usize);
            }
            SETTING_MAX_STREAM => {
              shared.state.borrow_mut().peer_max_stream = val;
            }
            SETTING_ENABLE_PUSH if val != 0 => fail = Some(CODE_PROTOCOL),
            SETTING_INITIAL_WINDOW => {
              if val > MAX_STREAM_ID {
                fail = Some(CODE_FLOW);
              } else if let Err(code) = shared.on_initial_window(val) {
                fail = Some(code);
              }
            }
            SETTING_MAX_FRAME => {
              if !(MAX_FRAME_SIZE as u32..=0x00ff_ffff).contains(&val) {
                fail = Some(CODE_PROTOCOL);
              } else {
                shared.state.borrow_mut().peer_max_frame = val as usize;
              }
            }
            _ => {}
          }
        }
        if let Some(code) = fail {
          shared.fail_with(code);
          return;
        }
        shared.push_frame(frame_buf(FRAME_SETTING, FLAG_ACK, 0, &[]));
      }
      FRAME_PING => {
        if frame.id != 0 || frame.payload.len() != 8 {
          shared.fail_with(if frame.id != 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        if frame.flag & FLAG_ACK == 0 {
          shared.push_frame(frame_buf(FRAME_PING, FLAG_ACK, 0, frame.payload.as_slice()));
        }
      }
      FRAME_WINDOW_UPDATE => {
        if frame.payload.len() != 4 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
        let raw = frame.payload.as_slice();
        let inc = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) & MAX_STREAM_ID;
        if frame.id != 0 {
          let idle = {
            let st = shared.state.borrow();
            frame.id >= st.next_id || frame.id % 2 == 0
          };
          if idle {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
        }
        if inc == 0 {
          if frame.id == 0 {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
          shared.cancel(frame.id, CODE_PROTOCOL);
          shared.push_event(frame.id, H2Event::Reset(CODE_PROTOCOL));
          continue;
        }
        if let Err(code) = shared.on_window(frame.id, inc) {
          if frame.id == 0 {
            shared.fail_with(code);
            return;
          }
          shared.cancel(frame.id, code);
          shared.push_event(frame.id, H2Event::Reset(code));
          continue;
        }
      }
      FRAME_GOAWAY => {
        if frame.id != 0 || frame.payload.len() < 8 {
          shared.fail_with(if frame.id != 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        let raw = frame.payload.as_slice();
        let last = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]) & MAX_STREAM_ID;
        let code = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
        shared.state.borrow_mut().goaway = true;
        let over: Vec<u32> = shared
          .state
          .borrow()
          .stream_map
          .keys()
          .copied()
          .filter(|id| *id > last)
          .collect();
        for id in over {
          shared.push_event(id, H2Event::Reset(code));
        }
        if code != CODE_NO_ERROR {
          shared.fail_all();
          return;
        }
      }
      FRAME_RST_STREAM => {
        if frame.id == 0 || frame.payload.len() != 4 {
          shared.fail_with(if frame.id == 0 {
            CODE_PROTOCOL
          } else {
            CODE_FRAME_SIZE
          });
          return;
        }
        // A reset for an idle stream is a connection error; a reset for a
        // stream that already closed is simply ignored.
        let idle = {
          let st = shared.state.borrow();
          frame.id >= st.next_id || frame.id % 2 == 0
        };
        if idle {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let raw = frame.payload.as_slice();
        let code = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        shared.push_event(frame.id, H2Event::Reset(code));
      }
      FRAME_PRIORITY => {
        if frame.id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        if frame.payload.len() != 5 {
          shared.fail_with(CODE_FRAME_SIZE);
          return;
        }
      }
      FRAME_DATA => {
        let id = frame.id;
        if id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let idle = {
          let st = shared.state.borrow();
          id >= st.next_id || id % 2 == 0
        };
        if idle {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let wire = frame.payload.len();
        let end = frame.flag & FLAG_END_STREAM != 0;
        let body = match frame::body_range(&frame) {
          Some(range) => frame.payload.slice(range),
          None => {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
        };
        let mut reset = None;
        let mut ended = false;
        let mut conn_over = false;
        let flush = {
          let mut st = shared.state.borrow_mut();
          // Consume the connection window on arrival; it is restored only when
          // `flush_conn_credit` actually queues the matching WINDOW_UPDATE.
          st.conn_recv_win -= wire as i64;
          if st.conn_recv_win < 0 {
            conn_over = true;
          } else {
            st.conn_recv_credit += wire;
          }
          let half = ((st.initial_win / 2) as usize).max(1);
          let flush = st.conn_recv_credit >= half;
          if let Some(slot) = st.stream_map.get_mut(&id) {
            if slot.ended {
              reset = Some(CODE_STREAM_CLOSED);
            } else if !slot.head_seen {
              // DATA before the initial HEADERS violates RFC 9113.
              reset = Some(CODE_PROTOCOL);
            } else {
              slot.recv_win -= wire as i64;
              if slot.recv_win < 0 {
                reset = Some(CODE_FLOW);
              } else {
                slot.event_li.push_back(H2Event::Data(body, wire));
                if end {
                  // gRPC always ends a response with trailers; a bare
                  // `END_STREAM` on DATA leaves the caller without a status.
                  slot.event_li.push_back(H2Event::End(EndStatus::Missing));
                  slot.ended = true;
                  ended = true;
                }
                gate_bump(&slot.gate);
              }
            }
          }
          flush
        };
        if conn_over {
          shared.fail_with(CODE_FLOW);
          return;
        }
        if flush {
          shared.flush_conn_credit();
        }
        if let Some(code) = reset {
          // A stream-level flow-control or state error only resets that
          // stream; the connection stays usable for every other call.
          shared.cancel(id, code);
          shared.push_event(id, H2Event::Reset(code));
        } else if ended {
          gate_bump(&shared.send_gate);
        }
      }
      FRAME_HEADER => {
        if frame.id == 0 {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let idle = {
          let st = shared.state.borrow();
          frame.id >= st.next_id || frame.id % 2 == 0
        };
        if idle {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        let Some(range) = frame::body_range(&frame) else {
          shared.fail_with(CODE_PROTOCOL);
          return;
        };
        let start = if frame.flag & FLAG_PRIORITY == 0 {
          range.start
        } else {
          let start = range.start + 5;
          if start > range.end {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
          start
        };
        let block = frame.payload.slice(start..range.end);
        let end_stream = frame.flag & FLAG_END_STREAM != 0;
        if frame.flag & FLAG_END_HEADER != 0 {
          if let Err(code) = deliver_head(&shared, &mut decoder, cfg, frame.id, &block, end_stream)
          {
            shared.fail_with(code);
            return;
          }
        } else {
          if block.len() > cfg.max_header_block {
            shared.fail_with(CODE_PROTOCOL);
            return;
          }
          let mut acc = LocalBufMut::with_shared_cap(block.len().max(1));
          acc.put_slice(block.as_slice());
          pending_head = Some(PendingHead {
            id: frame.id,
            acc,
            end_stream,
            frag: 1,
          });
        }
      }
      FRAME_CONTINUATION => {
        let Some(mut pending) = pending_head.take() else {
          shared.fail_with(CODE_PROTOCOL);
          return;
        };
        let Some(total) = pending.acc.len().checked_add(frame.payload.len()) else {
          shared.fail_with(CODE_PROTOCOL);
          return;
        };
        if pending.id != frame.id || total > cfg.max_header_block || pending.frag >= max_head_frag {
          shared.fail_with(CODE_PROTOCOL);
          return;
        }
        pending.acc.put_slice(frame.payload.as_slice());
        if frame.flag & FLAG_END_HEADER != 0 {
          let block = pending.acc.freeze();
          if let Err(code) = deliver_head(
            &shared,
            &mut decoder,
            cfg,
            pending.id,
            &block,
            pending.end_stream,
          ) {
            shared.fail_with(code);
            return;
          }
        } else {
          pending.frag += 1;
          pending_head = Some(pending);
        }
      }
      FRAME_PUSH_PROMISE => {
        shared.fail_with(CODE_PROTOCOL);
        return;
      }
      _ => {}
    }
  }
}
