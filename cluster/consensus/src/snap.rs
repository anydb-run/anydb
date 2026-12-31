//! Byte-budgeted chunked snapshot streaming over `hio_rpc` bidirectional streams.

use core::{cell::Cell, future::Future, mem::take, time::Duration};

use crc32c_simd::Crc32cHasher;
use hio_exec::{Either, select, timeout};
use hio_rpc::{
  CallBudget, CallCtx, ConnRpcClient, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, MsgKind, RpcConn,
  RpcErr, RpcFrame, RpcResult, RpcStream, decode_msg, encode_msg, read_rpc_frame, send_rpc_err,
  write_rpc_frame,
};
use memento_hash::NodeId;
use quepaxa_io::{Slot, Snapshot, SnapshotMeta};

use crate::{
  codec::{from_wire_voter_cfg, to_wire_voter_cfg},
  error::{DriverErr, DriverResult},
  proto::{
    ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, ERR_WITNESS_INTERNAL, M_SNAP_STREAM,
    SVC_WITNESS, SnapChunkMsg, SnapCreditMsg, SnapEndMsg, SnapStreamMeta, SnapStreamReq,
  },
  snap_budget::{SnapBudget, SnapBudgetGuard},
  spool::SnapSpoolStore,
  store::SnapPayloadReader,
};

/// Snapshot streaming limits shared by sender and receiver.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SnapStreamCfg {
  pub(crate) chunk_byte: usize,
  pub(crate) max_queue_bytes: usize,
  pub(crate) max_total_bytes: usize,
  pub(crate) timeout: Duration,
}

/// Server-side snapshot source streamed either from an inline buffer or an external chunk reader.
pub(crate) enum ServeSnap<R> {
  Inline(Snapshot),
  External { meta: SnapshotMeta, reader: R },
}

/// Receiver-side verified snapshot returned either inline (small) or via a bounded spool reader.
pub(crate) enum PulledSnapshot<R> {
  Inline(Snapshot),
  Spooled { meta: SnapshotMeta, reader: R },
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

/// Maps a call-context failure to its wire error code and status message.
fn snap_ctx_err(err: &RpcErr) -> (u16, &'static str) {
  match err {
    RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
    _ => (ERR_CANCELED, "request canceled"),
  }
}

/// Resolves the timeout budget for a snapshot stream, clamped to `max_timeout`.
///
/// Returns `None` only when the request context carries a deadline that already elapsed, so the
/// caller rejects the stream instead of granting a fresh budget. A context without any deadline
/// falls back to the local `max_timeout`, and a longer peer deadline is clamped so a remote
/// caller cannot pin server snapshot budget.
pub(crate) fn stream_timeout(ctx: &CallCtx, max_timeout: Duration) -> Option<Duration> {
  match ctx.remaining() {
    Some(rem) => Some(rem.min(max_timeout)),
    // No peer deadline: bound the stream by the locally configured timeout.
    None if ctx.deadline_ns().is_none() => Some(max_timeout),
    // Deadline elapsed between the caller's `check()` and this read.
    None => None,
  }
}

async fn cancel_snap_and_fail<C: RpcConn, T>(
  client: &ConnRpcClient<C>,
  stream: &mut C::Stream,
  err: DriverErr,
) -> DriverResult<T> {
  if let Err(cancel_err) = client.cancel(stream, SVC_WITNESS, M_SNAP_STREAM).await
    && !matches!(cancel_err, RpcErr::Closed | RpcErr::Canceled)
  {
    return Err(DriverErr::Rpc(
      format!("{err}; cancel: {cancel_err}").into(),
    ));
  }
  Err(err)
}

async fn wait_with_budget<C: RpcConn, F, T>(
  client: &ConnRpcClient<C>,
  stream: &mut C::Stream,
  call_budget: &CallBudget,
  fut: F,
) -> DriverResult<T>
where
  F: Future<Output = DriverResult<T>>,
{
  let Some(rem) = call_budget.remaining() else {
    return cancel_snap_and_fail(client, stream, DriverErr::Rpc("snapshot timeout".into())).await;
  };
  match timeout(rem, fut).await {
    Ok(Ok(val)) => Ok(val),
    Ok(Err(err)) => cancel_snap_and_fail(client, stream, err).await,
    Err(_) => cancel_snap_and_fail(client, stream, DriverErr::Rpc("snapshot timeout".into())).await,
  }
}

async fn cleanup_spool<S: SnapSpoolStore>(
  store: &S,
  spool: &mut Option<S::File>,
  cleanup_errs: &Cell<u64>,
) {
  if let Some(file) = spool.take() {
    store.cleanup_file(file, cleanup_errs).await;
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

async fn read_ext_chunk_exact<R: SnapPayloadReader>(
  reader: &mut R,
  offset: u64,
  want: usize,
  buf: &mut Vec<u8>,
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

  let mut scratch = Vec::new();
  while filled < want {
    let rem = want - filled;
    scratch.clear();
    let (n, returned) = reader
      .read_chunk_at(offset + filled as u64, rem, take(&mut scratch))
      .await
      .map_err(|e| RpcErr::Transport(e.to_string().into()))?;
    scratch = returned;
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

/// Serves a snapshot stream with strict byte-budget and peer credit enforcement.
pub(crate) async fn serve_snap_stream<St: RpcStream, R: SnapPayloadReader>(
  ctx: &CallCtx,
  snap: Option<ServeSnap<R>>,
  req: SnapStreamReq,
  cfg: SnapStreamCfg,
  budget: &SnapBudget,
  stream: &mut St,
) -> RpcResult<u64> {
  if let Err(err) = ctx.check() {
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
  if meta_hdr.through_slot.0 < req.min_slot || !ok_meta {
    if let ServeSnap::External { reader, .. } = snap {
      reader.close().await;
    }
    return send_rpc_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "snapshot does not satisfy min_slot",
    )
    .await
    .map(|()| 0);
  }
  if meta_hdr.total_bytes > cfg.max_total_bytes as u64 {
    if let ServeSnap::External { reader, .. } = snap {
      reader.close().await;
    }
    return send_rpc_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_SNAPSHOT_BUDGET,
      "snapshot exceeds max_total_bytes",
    )
    .await
    .map(|()| 0);
  }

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
  // Re-check the context after snapshot metadata verification so an expired or canceled request
  // never emits the first stream frame, and clamp any peer deadline to the local timeout.
  if let Err(err) = ctx.check() {
    let (code, msg) = snap_ctx_err(&err);
    return send_snap_err_and_fail(stream, code, msg, err).await;
  }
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
  write_rpc_frame(
    stream,
    &RpcFrame::new(
      MsgKind::StreamItem,
      SVC_WITNESS,
      M_SNAP_STREAM,
      meta_payload,
    ),
    false,
  )
  .await?;

  let mut held_guard = SnapBudgetGuard::empty(budget);
  let mut avail_peer = peer_win;
  let mut seq = 0_u64;
  let mut offset = 0_u64;
  let total_bytes = meta_hdr.total_bytes;
  let mut ext_buf = match &snap {
    ServeSnap::Inline(_) => Vec::new(),
    ServeSnap::External { .. } => Vec::with_capacity(chunk_byte),
  };
  let mut snap = snap;

  while offset < total_bytes {
    if let Err(err) = ctx.check() {
      let (code, msg) = snap_ctx_err(&err);
      return send_snap_err_and_fail(stream, code, msg, err).await;
    }

    let want = usize::try_from(total_bytes - offset)
      .unwrap_or(chunk_byte)
      .min(chunk_byte);

    // Wait for peer credit before reserving additional bytes on the stream.
    while avail_peer < want {
      let Some(rem) = call_budget.remaining() else {
        return send_snap_err_and_fail(
          stream,
          ERR_DEADLINE_EXCEEDED,
          "snapshot stream timeout",
          RpcErr::Timeout,
        )
        .await;
      };
      let frame_res = timeout(rem, read_rpc_frame(stream)).await;
      let frame = match frame_res {
        Ok(Ok(Some(f))) => f,
        Ok(Ok(None)) => return Err(RpcErr::Closed),
        Ok(Err(e)) => return Err(e),
        Err(_) => return Err(RpcErr::Timeout),
      };
      match frame.kind {
        MsgKind::Cancel => return Err(RpcErr::Canceled),
        MsgKind::StreamItem => {
          let credit: SnapCreditMsg = decode_msg(&frame.payload)?;
          let grant = credit.grant_bytes as usize;
          if grant == 0 {
            return send_snap_err_and_fail(
              stream,
              ERR_BAD_REQUEST,
              "zero snapshot credit grant",
              RpcErr::Status {
                code: ERR_BAD_REQUEST,
                msg: "zero snapshot credit grant".into(),
              },
            )
            .await;
          }
          avail_peer = avail_peer.saturating_add(grant).min(peer_win);
          held_guard.release_partial(grant);
        }
        _ => {
          return send_snap_err_and_fail(
            stream,
            ERR_WITNESS_INTERNAL,
            "unexpected snapshot control frame",
            RpcErr::Codec("unexpected snapshot control frame".into()),
          )
          .await;
        }
      }
    }

    let Some(rem) = call_budget.remaining() else {
      return Err(RpcErr::Timeout);
    };
    let chunk_guard = match select(timeout(rem, budget.acquire(want)), ctx.cancelled()).await {
      Either::Left(Ok(Ok(g))) => g,
      Either::Left(Ok(Err(DriverErr::SnapshotBudgetExceeded))) => {
        return send_snap_err_and_fail(
          stream,
          ERR_SNAPSHOT_BUDGET,
          "snapshot budget exceeded",
          RpcErr::Overloaded,
        )
        .await;
      }
      Either::Left(Ok(Err(e))) => return Err(RpcErr::Transport(e.to_string().into())),
      Either::Left(Err(_)) => return Err(RpcErr::Timeout),
      Either::Right(()) => return Err(RpcErr::Canceled),
    };
    held_guard.merge(chunk_guard);

    let chunk_slice: &[u8] = match &mut snap {
      ServeSnap::Inline(s) => {
        let start = offset as usize;
        &s.state_byte[start..start + want]
      }
      ServeSnap::External { reader, .. } => {
        read_ext_chunk_exact(reader, offset, want, &mut ext_buf).await?;
        &ext_buf[..want]
      }
    };

    let payload = encode_msg(&SnapChunkMsg {
      seq,
      offset,
      data: chunk_slice,
    })?;
    write_rpc_frame(
      stream,
      &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, payload),
      false,
    )
    .await?;
    avail_peer = avail_peer.saturating_sub(want);
    offset = offset.saturating_add(want as u64);
    seq = seq.saturating_add(1);
  }

  if let ServeSnap::External { reader, .. } = snap {
    reader.close().await;
  }

  let end_payload = encode_msg(&SnapEndMsg {
    total_bytes,
    chunk_cnt: seq,
    crc32: meta_hdr.crc32,
  })?;
  write_rpc_frame(
    stream,
    &RpcFrame::new(MsgKind::StreamEnd, SVC_WITNESS, M_SNAP_STREAM, end_payload),
    true,
  )
  .await?;
  Ok(seq)
}

pub(crate) struct SnapPullCtx<'a, S: SnapSpoolStore> {
  pub(crate) budget: &'a SnapBudget,
  pub(crate) spool_store: &'a S,
  pub(crate) cleanup_errs: &'a Cell<u64>,
}

/// Pulls a verified snapshot from a peer with bounded receiver-side byte accounting.
pub(crate) async fn fetch_snap_stream<C: RpcConn, S: SnapSpoolStore>(
  client: &ConnRpcClient<C>,
  self_id: NodeId,
  min_slot: Slot,
  cfg: SnapStreamCfg,
  ctx: SnapPullCtx<'_, S>,
) -> DriverResult<PulledSnapshot<S::Reader>> {
  let SnapPullCtx {
    budget,
    spool_store,
    cleanup_errs,
  } = ctx;
  let call_budget = CallBudget::from_timeout(cfg.timeout);
  let Some(rem_ms) = call_budget.remaining_ms() else {
    return Err(DriverErr::Rpc("snapshot timeout".into()));
  };
  let chunk_byte = cfg.chunk_byte.max(1).min(budget.max_bytes());
  let window_bytes = cfg.max_queue_bytes.max(chunk_byte).min(budget.max_bytes());
  let mut stream = client
    .open_stream()
    .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;

  let req = SnapStreamReq {
    from_node: self_id.0,
    min_slot: min_slot.0,
    chunk_byte: chunk_byte as u32,
    max_inflight_bytes: window_bytes as u32,
  };
  let req_payload = encode_msg(&req).map_err(|e| DriverErr::Rpc(e.to_string().into()))?;
  write_rpc_frame(
    &mut stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, req_payload)
      .with_timeout_ms(Some(rem_ms)),
    false,
  )
  .await
  .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;

  let meta_frame = match read_snap_frame(&mut stream, &call_budget).await {
    Ok(f) => f,
    Err(err) => return cancel_snap_and_fail(client, &mut stream, err).await,
  };
  let meta = match meta_frame.kind {
    MsgKind::RespErr => {
      if meta_frame.err_code == ERR_NO_SNAPSHOT {
        return Err(DriverErr::NoSnapshot);
      }
      if meta_frame.err_code == ERR_SNAPSHOT_BUDGET {
        return Err(DriverErr::SnapshotBudgetExceeded);
      }
      return Err(DriverErr::Rpc(
        String::from_utf8_lossy(&meta_frame.payload)
          .into_owned()
          .into(),
      ));
    }
    MsgKind::StreamItem => match decode_msg::<SnapStreamMeta>(&meta_frame.payload) {
      Ok(m) => m,
      Err(e) => {
        return cancel_snap_and_fail(client, &mut stream, DriverErr::Rpc(e.to_string().into()))
          .await;
      }
    },
    _ => {
      return cancel_snap_and_fail(
        client,
        &mut stream,
        DriverErr::Rpc("unexpected snapshot meta frame".into()),
      )
      .await;
    }
  };

  if meta.through_slot < min_slot.0 {
    return cancel_snap_and_fail(client, &mut stream, DriverErr::NoSnapshot).await;
  }
  let Ok(total_bytes) = usize::try_from(meta.total_bytes) else {
    return cancel_snap_and_fail(client, &mut stream, DriverErr::SnapshotBudgetExceeded).await;
  };
  if total_bytes > cfg.max_total_bytes
    || meta.chunk_byte == 0
    || meta.chunk_byte as usize > budget.max_bytes()
  {
    return cancel_snap_and_fail(client, &mut stream, DriverErr::SnapshotBudgetExceeded).await;
  }

  // Keep in-memory buffers accounted inside `total_guard` for the stream's full lifetime;
  // snapshots larger than the queue window spool chunks through a bounded single-chunk guard.
  let use_mem = total_bytes <= budget.max_bytes();
  let _admission = if use_mem {
    Some(
      wait_with_budget(
        client,
        &mut stream,
        &call_budget,
        budget.acquire_stream_admission(total_bytes),
      )
      .await?,
    )
  } else {
    None
  };
  let mut spool: Option<S::File> = None;
  match pull_snap_body(
    &mut stream,
    &call_budget,
    PullBodySpec {
      meta,
      total_bytes,
      use_mem,
    },
    ctx,
    &mut spool,
  )
  .await
  {
    Ok(snap) => Ok(snap),
    Err(PullBodyErr::Server(err)) => {
      cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
      Err(err)
    }
    Err(PullBodyErr::Stream(err)) => {
      cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
      cancel_snap_and_fail(client, &mut stream, err).await
    }
  }
}

struct PullBodySpec {
  meta: SnapStreamMeta,
  total_bytes: usize,
  use_mem: bool,
}

enum PullBodyErr {
  Server(DriverErr),
  Stream(DriverErr),
}

async fn acquire_chunk_with_budget(
  budget: &SnapBudget,
  use_mem: bool,
  chunk_len: usize,
  call_budget: &CallBudget,
) -> Result<SnapBudgetGuard, PullBodyErr> {
  let Some(rem) = call_budget.remaining() else {
    return Err(PullBodyErr::Stream(DriverErr::Rpc(
      "snapshot timeout".into(),
    )));
  };
  let res = if use_mem {
    timeout(rem, budget.acquire_admitted(chunk_len)).await
  } else {
    timeout(rem, budget.acquire(chunk_len)).await
  };
  match res {
    Ok(Ok(g)) => Ok(g),
    Ok(Err(err)) => Err(PullBodyErr::Stream(err)),
    Err(_) => Err(PullBodyErr::Stream(DriverErr::Rpc(
      "snapshot timeout".into(),
    ))),
  }
}

async fn pull_snap_body<St: RpcStream, S: SnapSpoolStore>(
  stream: &mut St,
  call_budget: &CallBudget,
  spec: PullBodySpec,
  ctx: SnapPullCtx<'_, S>,
  spool: &mut Option<S::File>,
) -> Result<PulledSnapshot<S::Reader>, PullBodyErr> {
  let PullBodySpec {
    meta,
    total_bytes,
    use_mem,
  } = spec;
  let SnapPullCtx {
    budget,
    spool_store,
    cleanup_errs,
  } = ctx;
  let mut state_byte = Vec::new();
  let mut stream_crc = Crc32cHasher::new();
  let mut total_guard = SnapBudgetGuard::empty(budget);
  let mut received_bytes = 0_usize;
  let mut expected_seq = 0_u64;
  let mut expected_off = 0_u64;

  loop {
    let frame = read_snap_frame(stream, call_budget)
      .await
      .map_err(PullBodyErr::Stream)?;
    match frame.kind {
      MsgKind::RespErr => {
        return Err(PullBodyErr::Server(DriverErr::Rpc(
          String::from_utf8_lossy(&frame.payload).into_owned().into(),
        )));
      }
      MsgKind::StreamItem => {
        let chunk: SnapChunkMsg = decode_msg(&frame.payload)
          .map_err(|e| PullBodyErr::Stream(DriverErr::Rpc(e.to_string().into())))?;
        let chunk_len = chunk.data.len();
        if chunk_len == 0 {
          return Err(PullBodyErr::Stream(DriverErr::CorruptRecord(
            "empty snapshot chunk".into(),
          )));
        }
        if chunk.seq != expected_seq
          || chunk.offset != expected_off
          || chunk_len > meta.chunk_byte as usize
          || received_bytes.saturating_add(chunk_len) > total_bytes
        {
          return Err(PullBodyErr::Stream(DriverErr::CorruptRecord(
            "snapshot chunk bounds mismatch".into(),
          )));
        }

        let guard = acquire_chunk_with_budget(budget, use_mem, chunk_len, call_budget).await?;
        stream_crc.update(&chunk.data);
        if use_mem {
          total_guard.merge(guard);
          state_byte.extend_from_slice(&chunk.data);
        } else {
          let dst = match spool {
            Some(s) => s,
            None => {
              let created = spool_store
                .create_spool(total_bytes)
                .await
                .map_err(PullBodyErr::Stream)?;
              spool.insert(created)
            }
          };
          spool_store
            .write_chunk(dst, chunk.data)
            .await
            .map_err(PullBodyErr::Stream)?;
          drop(guard);
        }
        received_bytes = received_bytes.saturating_add(chunk_len);
        expected_seq = expected_seq.saturating_add(1);
        expected_off = expected_off.saturating_add(chunk_len as u64);

        // Replenish sender credit only while more chunks remain; a normal server
        // drop after `StreamEnd` may emit `STOP_SENDING(0)` mapped to `Closed`.
        if received_bytes < total_bytes {
          let credit_payload = encode_msg(&SnapCreditMsg {
            grant_bytes: chunk_len as u32,
          })
          .map_err(|e| PullBodyErr::Stream(DriverErr::Rpc(e.to_string().into())))?;
          let credit_frame = RpcFrame::new(
            MsgKind::StreamItem,
            SVC_WITNESS,
            M_SNAP_STREAM,
            credit_payload,
          );
          if let Err(err) = write_rpc_frame(stream, &credit_frame, false).await
            && !matches!(err, RpcErr::Canceled | RpcErr::Closed)
          {
            return Err(PullBodyErr::Stream(DriverErr::Rpc(err.to_string().into())));
          }
        }
      }
      MsgKind::StreamEnd => {
        let end: SnapEndMsg = decode_msg(&frame.payload)
          .map_err(|e| PullBodyErr::Stream(DriverErr::Rpc(e.to_string().into())))?;
        if end.total_bytes != received_bytes as u64
          || received_bytes != total_bytes
          || end.chunk_cnt != expected_seq
          || end.crc32 != meta.crc32
          || stream_crc.finalize() != meta.crc32
        {
          if let Some(file) = spool.take() {
            spool_store.cleanup_file(file, cleanup_errs).await;
          }
          return Err(PullBodyErr::Stream(DriverErr::CorruptSnapshot));
        }
        let voter_cfg = meta
          .voter_cfg
          .clone()
          .map(from_wire_voter_cfg)
          .transpose()
          .map_err(|_| PullBodyErr::Stream(DriverErr::CorruptSnapshot))?;
        let pending_cfg = meta
          .pending_cfg
          .clone()
          .map(from_wire_voter_cfg)
          .transpose()
          .map_err(|_| PullBodyErr::Stream(DriverErr::CorruptSnapshot))?;
        let origin_watermarks = meta
          .origin_watermarks
          .iter()
          .map(|&(origin, inc, seq)| (NodeId(origin), inc, seq))
          .collect();
        if let Some(file) = spool.take() {
          let snap_meta = SnapshotMeta {
            through_slot: Slot(meta.through_slot),
            total_bytes: meta.total_bytes,
            crc32: meta.crc32,
            voter_cfg,
            pending_cfg,
            origin_watermarks,
          };
          if !snap_meta.verify_meta() {
            spool_store.cleanup_file(file, cleanup_errs).await;
            return Err(PullBodyErr::Stream(DriverErr::CorruptSnapshot));
          }
          let reader = match spool_store.open_reader(file) {
            Ok(r) => r,
            Err(err) => return Err(PullBodyErr::Stream(err)),
          };
          return Ok(PulledSnapshot::Spooled {
            meta: snap_meta,
            reader,
          });
        }
        let snap = Snapshot {
          through_slot: Slot(meta.through_slot),
          state_byte,
          crc32: meta.crc32,
          voter_cfg,
          pending_cfg,
          origin_watermarks,
        };
        if !snap.verify_meta() {
          return Err(PullBodyErr::Stream(DriverErr::CorruptSnapshot));
        }
        return Ok(PulledSnapshot::Inline(snap));
      }
      _ => {
        return Err(PullBodyErr::Stream(DriverErr::Rpc(
          "unexpected snapshot stream frame".into(),
        )));
      }
    }
  }
}

async fn read_snap_frame<St: RpcStream>(
  stream: &mut St,
  budget: &CallBudget,
) -> DriverResult<RpcFrame> {
  let Some(rem) = budget.remaining() else {
    return Err(DriverErr::Rpc("snapshot timeout".into()));
  };
  match timeout(rem, read_rpc_frame(stream)).await {
    Ok(Ok(Some(frame))) => Ok(frame),
    Ok(Ok(None)) => Err(DriverErr::Rpc("snapshot stream closed early".into())),
    Ok(Err(err)) => Err(DriverErr::Rpc(err.to_string().into())),
    Err(_) => Err(DriverErr::Rpc("snapshot timeout".into())),
  }
}
