//! Server-side budgeted snapshot sender with cancel-safe credit frame draining.

use core::mem::take;
use std::time::Duration;

use hio_exec::{Either, select, timeout};
use hio_rpc::{
  CallBudget, CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, MsgKind, RpcErr, RpcFrame, RpcResult,
  RpcStream, decode_msg, encode_msg, send_rpc_err, write_rpc_frame,
};
use quepaxa_io::{Snapshot, SnapshotMeta};

use super::SnapStreamCfg;
use crate::{
  codec::to_wire_voter_cfg,
  error::DriverErr,
  proto::{
    ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, ERR_WITNESS_INTERNAL, M_SNAP_STREAM,
    SVC_WITNESS, SnapChunkMsg, SnapCreditMsg, SnapEndMsg, SnapStreamMeta, SnapStreamReq,
  },
  snap_budget::{SnapBudget, SnapBudgetGuard},
  store::SnapPayloadReader,
};

const RPC_FRAME_VER: u8 = 2;
const RPC_FLAG_TIMEOUT: u8 = 0x01;
const RPC_FLAG_HLC: u8 = 0x02;
const RPC_FLAG_IDEM: u8 = 0x04;
const RPC_KNOWN_FLAGS: u8 = RPC_FLAG_TIMEOUT | RPC_FLAG_HLC | RPC_FLAG_IDEM;
const RPC_FIXED_HEAD_LEN: usize = 17;
const MAX_CREDIT_PAYLOAD_LEN: usize = 4 * 1024;
const KIND_STREAM_ITEM: u8 = 2;
const KIND_CANCEL: u8 = 6;

/// Server-side snapshot source streamed either from an inline buffer or an external chunk reader.
pub(crate) enum ServeSnap<R> {
  Inline(Snapshot),
  External { meta: SnapshotMeta, reader: R },
}

enum CreditFrameState {
  FixedHead {
    buf: [u8; RPC_FIXED_HEAD_LEN],
    filled: usize,
  },
  OptHead {
    kind_code: u8,
    payload_len: usize,
    buf: [u8; 24],
    total: usize,
    filled: usize,
  },
  Payload {
    kind_code: u8,
    buf: Vec<u8>,
    filled: usize,
  },
}

/// Cancel-safe incremental decoder for inbound snapshot control/credit RPC frames.
///
/// Every `.await` performs a single `stream.recv_chunk_into` writing directly into
/// persistent state, so dropping `next_frame` inside `select` never loses partial bytes.
struct CreditFrameReader {
  state: CreditFrameState,
}

impl CreditFrameReader {
  fn new() -> Self {
    Self {
      state: CreditFrameState::FixedHead {
        buf: [0_u8; RPC_FIXED_HEAD_LEN],
        filled: 0,
      },
    }
  }

  async fn next_frame<St: RpcStream>(
    &mut self,
    stream: &mut St,
  ) -> RpcResult<Option<(u8, Vec<u8>)>> {
    loop {
      match &mut self.state {
        CreditFrameState::FixedHead { buf, filled } => {
          let n = stream.recv_chunk_into(&mut buf[*filled..]).await?;
          if n == 0 {
            return if *filled == 0 {
              Ok(None)
            } else {
              Err(RpcErr::Closed)
            };
          }
          *filled += n;
          if *filled < RPC_FIXED_HEAD_LEN {
            continue;
          }
          if buf[0] != RPC_FRAME_VER {
            return Err(RpcErr::Codec(
              format!("unsupported rpc frame version {}", buf[0]).into(),
            ));
          }
          let kind_code = buf[1];
          let flags = buf[2];
          if flags & !RPC_KNOWN_FLAGS != 0 {
            return Err(RpcErr::Codec(
              format!("unknown rpc frame flags 0x{flags:02x}").into(),
            ));
          }
          let payload_len = u32::from_le_bytes([buf[13], buf[14], buf[15], buf[16]]) as usize;
          if payload_len > MAX_CREDIT_PAYLOAD_LEN {
            return Err(RpcErr::Codec(Box::from(
              "snapshot control payload exceeds limit",
            )));
          }
          let opt_cnt = usize::from(flags & RPC_FLAG_TIMEOUT != 0)
            + usize::from(flags & RPC_FLAG_HLC != 0)
            + usize::from(flags & RPC_FLAG_IDEM != 0);
          if opt_cnt > 0 {
            self.state = CreditFrameState::OptHead {
              kind_code,
              payload_len,
              buf: [0_u8; 24],
              total: opt_cnt * 8,
              filled: 0,
            };
          } else if payload_len > 0 {
            self.state = CreditFrameState::Payload {
              kind_code,
              buf: vec![0_u8; payload_len],
              filled: 0,
            };
          } else {
            self.state = CreditFrameState::FixedHead {
              buf: [0_u8; RPC_FIXED_HEAD_LEN],
              filled: 0,
            };
            return Ok(Some((kind_code, Vec::new())));
          }
        }
        CreditFrameState::OptHead {
          kind_code,
          payload_len,
          buf,
          total,
          filled,
        } => {
          let n = stream.recv_chunk_into(&mut buf[*filled..*total]).await?;
          if n == 0 {
            return Err(RpcErr::Closed);
          }
          *filled += n;
          if *filled < *total {
            continue;
          }
          let kc = *kind_code;
          let plen = *payload_len;
          if plen > 0 {
            self.state = CreditFrameState::Payload {
              kind_code: kc,
              buf: vec![0_u8; plen],
              filled: 0,
            };
          } else {
            self.state = CreditFrameState::FixedHead {
              buf: [0_u8; RPC_FIXED_HEAD_LEN],
              filled: 0,
            };
            return Ok(Some((kc, Vec::new())));
          }
        }
        CreditFrameState::Payload {
          kind_code,
          buf,
          filled,
        } => {
          let n = stream.recv_chunk_into(&mut buf[*filled..]).await?;
          if n == 0 {
            return Err(RpcErr::Closed);
          }
          *filled += n;
          if *filled < buf.len() {
            continue;
          }
          let kc = *kind_code;
          let payload = take(buf);
          self.state = CreditFrameState::FixedHead {
            buf: [0_u8; RPC_FIXED_HEAD_LEN],
            filled: 0,
          };
          return Ok(Some((kc, payload)));
        }
      }
    }
  }
}

async fn send_snap_err_and_fail<St: RpcStream>(
  stream: &mut St,
  code: u16,
  msg: &str,
  err: RpcErr,
) -> RpcResult<u64> {
  if let Err(send_io) = send_rpc_err(stream, SVC_WITNESS, M_SNAP_STREAM, code, msg).await
    && !matches!(send_io, RpcErr::Closed | RpcErr::Canceled)
  {
    return Err(send_io);
  }
  Err(err)
}

fn snap_ctx_err(err: &RpcErr) -> (u16, &'static str) {
  match err {
    RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
    _ => (ERR_CANCELED, "request canceled"),
  }
}

/// Resolves the timeout budget for a snapshot stream, clamped to `max_timeout`.
pub(crate) fn stream_timeout(ctx: &CallCtx, max_timeout: Duration) -> Option<Duration> {
  match ctx.remaining() {
    Some(rem) => Some(rem.min(max_timeout)),
    None if ctx.deadline_ns().is_none() => Some(max_timeout),
    None => None,
  }
}

/// Validates and parses an incoming `M_SNAP_STREAM` request frame.
pub(crate) fn parse_snap_req(first: &RpcFrame) -> Result<SnapStreamReq, (u16, String)> {
  if first.kind != MsgKind::StreamItem {
    return Err((
      ERR_BAD_REQUEST,
      "snapshot stream expects StreamItem init frame".to_owned(),
    ));
  }
  decode_msg::<SnapStreamReq>(&first.payload).map_err(|e| (ERR_BAD_REQUEST, e.to_string()))
}

async fn write_snap_frame_checked<St: RpcStream>(
  stream: &mut St,
  frame: &RpcFrame,
  fin: bool,
  ctx: &CallCtx,
  call_budget: &CallBudget,
) -> RpcResult<()> {
  if let Err(err) = ctx.check() {
    let (code, msg) = snap_ctx_err(&err);
    return send_snap_err_and_fail(stream, code, msg, err)
      .await
      .map(|_| ());
  }
  let Some(rem) = call_budget.remaining() else {
    return send_snap_err_and_fail(
      stream,
      ERR_DEADLINE_EXCEEDED,
      "snapshot stream timeout",
      RpcErr::Timeout,
    )
    .await
    .map(|_| ());
  };
  match select(
    ctx.cancelled(),
    timeout(rem, write_rpc_frame(stream, frame, fin)),
  )
  .await
  {
    Either::Left(()) => Err(RpcErr::Canceled),
    Either::Right(Ok(res)) => res,
    Either::Right(Err(_elapsed)) => Err(RpcErr::Timeout),
  }
}

async fn read_ext_chunk_exact<R: SnapPayloadReader>(
  reader: &mut R,
  offset: u64,
  want: usize,
  buf: &mut Vec<u8>,
  scratch: &mut Vec<u8>,
) -> RpcResult<()> {
  buf.clear();
  if want == 0 {
    return Ok(());
  }
  if buf.capacity() < want {
    buf.reserve(want - buf.capacity());
  }
  let cur = take(buf);
  let (n, mut returned) = reader
    .read_chunk_at(offset, want, cur)
    .await
    .map_err(|e| RpcErr::Transport(e.to_string().into()))?;
  if n == 0 {
    *buf = returned;
    return Err(RpcErr::Transport("unexpected snapshot EOF".into()));
  }
  let mut filled = n.min(want);
  returned.truncate(filled);
  *buf = returned;

  while filled < want {
    let rem = want - filled;
    scratch.clear();
    let (n, returned) = reader
      .read_chunk_at(offset + filled as u64, rem, take(scratch))
      .await
      .map_err(|e| RpcErr::Transport(e.to_string().into()))?;
    *scratch = returned;
    if n == 0 {
      return Err(RpcErr::Transport("unexpected snapshot EOF".into()));
    }
    let take_n = n.min(rem);
    buf.extend_from_slice(&scratch[..take_n]);
    filled += take_n;
  }
  buf.truncate(filled);
  Ok(())
}

async fn apply_credit_frame<St: RpcStream>(
  frame_res: RpcResult<Option<(u8, Vec<u8>)>>,
  stream: &mut St,
  peer_win: usize,
  avail_peer: &mut usize,
  held_guard: &mut SnapBudgetGuard,
) -> RpcResult<()> {
  let (kind_code, payload) = match frame_res {
    Ok(Some(f)) => f,
    Ok(None) => return Err(RpcErr::Closed),
    Err(e) => return Err(e),
  };
  match kind_code {
    KIND_CANCEL => Err(RpcErr::Canceled),
    KIND_STREAM_ITEM => {
      let credit: SnapCreditMsg = decode_msg(&payload)?;
      let grant = credit.grant_bytes as usize;
      let in_flight = peer_win.saturating_sub(*avail_peer);
      if grant == 0 || grant > in_flight {
        let msg = if grant == 0 {
          "zero snapshot credit grant"
        } else {
          "snapshot credit grant exceeds in-flight bytes"
        };
        return send_snap_err_and_fail(
          stream,
          ERR_BAD_REQUEST,
          msg,
          RpcErr::Status {
            code: ERR_BAD_REQUEST,
            msg: msg.into(),
          },
        )
        .await
        .map(|_| ());
      }
      *avail_peer += grant;
      held_guard.release_partial(grant);
      Ok(())
    }
    _ => send_snap_err_and_fail(
      stream,
      ERR_WITNESS_INTERNAL,
      "unexpected snapshot control frame",
      RpcErr::Codec("unexpected snapshot control frame".into()),
    )
    .await
    .map(|_| ()),
  }
}

struct ServeBodyCtx<'a> {
  ctx: &'a CallCtx,
  req: &'a SnapStreamReq,
  meta_hdr: &'a SnapshotMeta,
  cfg: &'a SnapStreamCfg,
  budget: &'a SnapBudget,
}

async fn serve_snap_body<St: RpcStream, R: SnapPayloadReader>(
  body: ServeBodyCtx<'_>,
  snap: &mut Option<ServeSnap<R>>,
  stream: &mut St,
) -> RpcResult<u64> {
  let ServeBodyCtx {
    ctx,
    req,
    meta_hdr,
    cfg,
    budget,
  } = body;
  let max_chunk = cfg.chunk_byte.max(1).min(budget.max_bytes());
  let chunk_byte = (req.chunk_byte as usize).clamp(1, max_chunk);
  let peer_win = (req.max_inflight_bytes as usize)
    .max(chunk_byte)
    .min(budget.max_bytes());

  let wire_meta = SnapStreamMeta {
    through_slot: meta_hdr.through_slot.0,
    total_bytes: meta_hdr.total_bytes,
    crc32: meta_hdr.crc32,
    chunk_byte: chunk_byte as u32,
    voter_cfg: meta_hdr.voter_cfg.as_ref().map(to_wire_voter_cfg),
    pending_cfg: meta_hdr.pending_cfg.as_ref().map(to_wire_voter_cfg),
    origin_watermarks: meta_hdr
      .origin_watermarks
      .iter()
      .map(|&(origin, inc, seq)| (origin.0, inc, seq))
      .collect(),
  };
  let Some(deadline) = stream_timeout(ctx, cfg.timeout) else {
    return send_snap_err_and_fail(
      stream,
      ERR_DEADLINE_EXCEEDED,
      "deadline exceeded",
      RpcErr::Timeout,
    )
    .await;
  };
  let call_budget = CallBudget::from_timeout(deadline);
  let meta_payload = encode_msg(&wire_meta)?;
  write_snap_frame_checked(
    stream,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_WITNESS,
      M_SNAP_STREAM,
      meta_payload,
    ),
    false,
    ctx,
    &call_budget,
  )
  .await?;

  let mut held_guard = SnapBudgetGuard::empty(budget);
  let mut credit_reader = CreditFrameReader::new();
  let mut avail_peer = peer_win;
  let mut seq = 0_u64;
  let mut offset = 0_u64;
  let total_bytes = meta_hdr.total_bytes;
  let is_ext = matches!(snap.as_ref(), Some(ServeSnap::External { .. }));
  let mut ext_buf = if is_ext {
    Vec::with_capacity(chunk_byte)
  } else {
    Vec::new()
  };
  let mut ext_scratch = Vec::new();

  while offset < total_bytes {
    let want = usize::try_from(total_bytes - offset)
      .unwrap_or(chunk_byte)
      .min(chunk_byte);

    // Unified credit-drain and budget-acquire loop: when waiting on shared `budget`,
    // keep draining peer credit cancel-safely so `held_guard` releases promptly and
    // concurrent snapshot streams cannot deadlock each other.
    let chunk_guard = loop {
      if let Err(err) = ctx.check() {
        let (code, msg) = snap_ctx_err(&err);
        return send_snap_err_and_fail(stream, code, msg, err).await;
      }
      let Some(rem) = call_budget.remaining() else {
        return send_snap_err_and_fail(
          stream,
          ERR_DEADLINE_EXCEEDED,
          "snapshot stream timeout",
          RpcErr::Timeout,
        )
        .await;
      };
      if avail_peer < want {
        match select(
          timeout(rem, credit_reader.next_frame(stream)),
          ctx.cancelled(),
        )
        .await
        {
          Either::Left(Ok(frame_res)) => {
            apply_credit_frame(
              frame_res,
              stream,
              peer_win,
              &mut avail_peer,
              &mut held_guard,
            )
            .await?;
            continue;
          }
          Either::Left(Err(_)) => {
            return send_snap_err_and_fail(
              stream,
              ERR_DEADLINE_EXCEEDED,
              "snapshot stream timeout",
              RpcErr::Timeout,
            )
            .await;
          }
          Either::Right(()) => {
            let (code, msg) = snap_ctx_err(&RpcErr::Canceled);
            return send_snap_err_and_fail(stream, code, msg, RpcErr::Canceled).await;
          }
        }
      }
      match select(
        ctx.cancelled(),
        select(
          timeout(rem, budget.acquire(want)),
          credit_reader.next_frame(stream),
        ),
      )
      .await
      {
        Either::Left(()) => {
          let (code, msg) = snap_ctx_err(&RpcErr::Canceled);
          return send_snap_err_and_fail(stream, code, msg, RpcErr::Canceled).await;
        }
        Either::Right(Either::Left(Ok(Ok(g)))) => break g,
        Either::Right(Either::Left(Ok(Err(DriverErr::SnapshotBudgetExceeded)))) => {
          return send_snap_err_and_fail(
            stream,
            ERR_SNAPSHOT_BUDGET,
            "snapshot budget exceeded",
            RpcErr::Overloaded,
          )
          .await;
        }
        Either::Right(Either::Left(Ok(Err(e)))) => {
          return Err(RpcErr::Transport(e.to_string().into()));
        }
        Either::Right(Either::Left(Err(_))) => {
          return send_snap_err_and_fail(
            stream,
            ERR_DEADLINE_EXCEEDED,
            "snapshot stream timeout",
            RpcErr::Timeout,
          )
          .await;
        }
        Either::Right(Either::Right(frame_res)) => {
          apply_credit_frame(
            frame_res,
            stream,
            peer_win,
            &mut avail_peer,
            &mut held_guard,
          )
          .await?;
        }
      }
    };
    held_guard.merge(chunk_guard);

    let chunk_slice: &[u8] = match snap.as_mut() {
      Some(ServeSnap::Inline(s)) => {
        let start = offset as usize;
        &s.state_byte[start..start + want]
      }
      Some(ServeSnap::External { reader, .. }) => {
        read_ext_chunk_exact(reader, offset, want, &mut ext_buf, &mut ext_scratch).await?;
        &ext_buf[..want]
      }
      None => return Err(RpcErr::Transport("snapshot source missing".into())),
    };

    let payload = encode_msg(&SnapChunkMsg {
      seq,
      offset,
      data: chunk_slice,
    })?;
    write_snap_frame_checked(
      stream,
      &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, payload),
      false,
      ctx,
      &call_budget,
    )
    .await?;
    avail_peer = avail_peer.saturating_sub(want);
    offset = offset.saturating_add(want as u64);
    seq = seq.saturating_add(1);
  }

  if let Some(ServeSnap::External { reader, .. }) = snap.take() {
    reader.close().await;
  }

  let end_payload = encode_msg(&SnapEndMsg {
    total_bytes,
    chunk_cnt: seq,
    crc32: meta_hdr.crc32,
  })?;
  write_snap_frame_checked(
    stream,
    &RpcFrame::new(MsgKind::StreamEnd, SVC_WITNESS, M_SNAP_STREAM, end_payload),
    true,
    ctx,
    &call_budget,
  )
  .await?;
  Ok(seq)
}

/// Serves a snapshot stream with strict byte-budget and cancel-safe peer credit enforcement.
pub(crate) async fn serve_snap_stream<St: RpcStream, R: SnapPayloadReader>(
  ctx: &CallCtx,
  snap: Option<ServeSnap<R>>,
  req: SnapStreamReq,
  cfg: SnapStreamCfg,
  budget: &SnapBudget,
  stream: &mut St,
) -> RpcResult<u64> {
  if let Err(err) = ctx.check() {
    if let Some(ServeSnap::External { reader, .. }) = snap {
      reader.close().await;
    }
    let (code, msg) = snap_ctx_err(&err);
    return send_rpc_err(stream, SVC_WITNESS, M_SNAP_STREAM, code, msg)
      .await
      .map(|()| 0);
  }
  let Some(snap) = snap else {
    return send_rpc_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "no snapshot available",
    )
    .await
    .map(|()| 0);
  };

  let (meta_hdr, ok_meta) = match &snap {
    ServeSnap::Inline(s) => (s.meta(), s.verify()),
    ServeSnap::External { meta, .. } => (meta.clone(), meta.verify_meta()),
  };
  let mut snap_opt = Some(snap);
  let res = if meta_hdr.through_slot.0 < req.min_slot || !ok_meta {
    send_rpc_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "snapshot does not satisfy min_slot",
    )
    .await
    .map(|()| 0)
  } else if meta_hdr.total_bytes > cfg.max_total_bytes as u64 {
    send_rpc_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_SNAPSHOT_BUDGET,
      "snapshot exceeds max_total_bytes",
    )
    .await
    .map(|()| 0)
  } else {
    serve_snap_body(
      ServeBodyCtx {
        ctx,
        req: &req,
        meta_hdr: &meta_hdr,
        cfg: &cfg,
        budget,
      },
      &mut snap_opt,
      stream,
    )
    .await
  };
  if let Some(ServeSnap::External { reader, .. }) = snap_opt {
    reader.close().await;
  }
  res
}
