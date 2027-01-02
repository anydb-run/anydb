//! Pipelined streaming range window reader and sender for `GetObject`.

use core::{
  future::{Future, poll_fn, ready},
  mem,
  pin::pin,
  task::Poll,
};

use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjStreamStore,
  RangeSpec, StreamGetReq,
};
use hio::{
  buf::LocalBuf,
  srv::{ChunkSendErr, ChunkTx},
};

async fn read_verified_range_window<O: ObjStreamStore>(
  obj: &O,
  obj_key: &ObjKey,
  pos: u64,
  win_len: u64,
  tx: &ChunkTx,
) -> Result<Vec<LocalBuf>, ObjErr> {
  let len =
    u32::try_from(win_len).map_err(|_| ObjErr::InvalidArg("range window overflow".into()))?;
  let req = StreamGetReq {
    key: obj_key.clone(),
    range: Some(RangeSpec { off: pos, len }),
    chunk_byte: DEFAULT_CHUNK_BYTE,
    max_inflight: MAX_INFLIGHT_CHUNKS,
  };
  let mut out = Vec::with_capacity((len as usize).div_ceil(DEFAULT_CHUNK_BYTE));
  let mut pending_tail: Vec<u8> = Vec::new();
  let mut remaining = Some(len as usize);
  let sent = obj
    .get_stream(req, |chunk| {
      if tx.is_closed() {
        return ready(Err(ObjErr::Cancelled));
      }
      let left_opt = remaining
        .filter(|_| (1..=DEFAULT_CHUNK_BYTE).contains(&chunk.len()))
        .and_then(|left| left.checked_sub(chunk.len()));
      remaining = left_opt;
      let Some(left) = left_opt else {
        return ready(Err(ObjErr::Backend("invalid streaming range chunk".into())));
      };
      // Adopt full or final-tail buffers directly without copying or reallocating.
      if pending_tail.is_empty() && (chunk.len() == DEFAULT_CHUNK_BYTE || left == 0) {
        out.push(LocalBuf::from_vec(chunk));
      } else {
        if pending_tail.is_empty() {
          let target = chunk.len().saturating_add(left).min(DEFAULT_CHUNK_BYTE);
          pending_tail.reserve(target);
        }
        let room = DEFAULT_CHUNK_BYTE - pending_tail.len();
        if chunk.len() <= room {
          pending_tail.extend_from_slice(&chunk);
          if pending_tail.len() == DEFAULT_CHUNK_BYTE {
            out.push(LocalBuf::from_vec(mem::take(&mut pending_tail)));
          }
        } else {
          pending_tail.extend_from_slice(&chunk[..room]);
          out.push(LocalBuf::from_vec(mem::take(&mut pending_tail)));
          let rem_slice = &chunk[room..];
          let next_target = rem_slice.len().saturating_add(left).min(DEFAULT_CHUNK_BYTE);
          pending_tail.reserve(next_target);
          pending_tail.extend_from_slice(rem_slice);
        }
      }
      ready(Ok(()))
    })
    .await?;
  if remaining != Some(0) || sent != win_len {
    return Err(ObjErr::Backend(
      "streaming range window length mismatch".into(),
    ));
  }
  if !pending_tail.is_empty() {
    out.push(LocalBuf::from_vec(pending_tail));
  }
  Ok(out)
}

async fn send_window_chunks(tx: &ChunkTx, chunks: Vec<LocalBuf>) -> Result<(), ObjErr> {
  for buf in chunks {
    match tx.try_send(buf) {
      Ok(()) => {}
      Err(ChunkSendErr::Closed) => return Err(ObjErr::Cancelled),
      Err(ChunkSendErr::Full(buf)) => {
        tx.send(buf).await.map_err(|_| ObjErr::Cancelled)?;
      }
    }
  }
  Ok(())
}

async fn send_and_prefetch_window<A, B, T>(send_fut: A, prefetch_fut: B) -> Result<T, ObjErr>
where
  A: Future<Output = Result<(), ObjErr>>,
  B: Future<Output = Result<T, ObjErr>>,
{
  let mut send_fut = pin!(send_fut);
  let mut prefetch_fut = pin!(prefetch_fut);
  let mut send_done = false;
  let mut prefetch_out: Option<Result<T, ObjErr>> = None;
  poll_fn(|cx| {
    if !send_done {
      match send_fut.as_mut().poll(cx) {
        Poll::Ready(Ok(())) => send_done = true,
        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
        Poll::Pending => {}
      }
    }
    if prefetch_out.is_none()
      && let Poll::Ready(res) = prefetch_fut.as_mut().poll(cx)
    {
      prefetch_out = Some(res);
    }
    if send_done && let Some(res) = prefetch_out.take() {
      Poll::Ready(res)
    } else {
      Poll::Pending
    }
  })
  .await
}

pub(super) async fn stream_obj_range_windows<O: ObjStreamStore>(
  obj: &O,
  obj_key: &ObjKey,
  start: u64,
  end: u64,
  window_byte: u64,
  tx: &ChunkTx,
) -> Result<u64, ObjErr> {
  // The configured window is a ceiling. Each window is fully verified before any
  // of its chunks are sent, while the next window is prefetched concurrently.
  let capped_win = window_byte.clamp(1, MAX_SMALL_OBJ_BYTE as u64);
  if tx.is_closed() {
    return Err(ObjErr::Cancelled);
  }
  let first_len = (end - start).min(capped_win - 1) + 1;
  let mut cur_chunks = read_verified_range_window(obj, obj_key, start, first_len, tx).await?;
  let mut cur_pos = start;
  let mut cur_len = first_len;
  let mut sent_total = 0_u64;

  loop {
    let next_start = cur_pos.checked_add(cur_len).filter(|&n| n <= end);
    let Some(next_pos) = next_start else {
      send_window_chunks(tx, cur_chunks).await?;
      sent_total = sent_total.saturating_add(cur_len);
      break;
    };
    if tx.is_closed() {
      return Err(ObjErr::Cancelled);
    }
    let next_len = (end - next_pos).min(capped_win - 1) + 1;
    let next_chunks = send_and_prefetch_window(
      send_window_chunks(tx, cur_chunks),
      read_verified_range_window(obj, obj_key, next_pos, next_len, tx),
    )
    .await?;
    sent_total = sent_total.saturating_add(cur_len);
    cur_chunks = next_chunks;
    cur_pos = next_pos;
    cur_len = next_len;
  }
  Ok(sent_total)
}
