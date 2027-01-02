//! Receiver-side bounded snapshot pull and spooling over `hio_rpc` streams.

use core::{cell::Cell, future::Future, time::Duration};

use crc32c_simd::Crc32cHasher;
use hio_exec::timeout;
use hio_rpc::{
  CallBudget, ConnRpcClient, MsgKind, RpcConn, RpcErr, RpcFrame, RpcStream, decode_msg, encode_msg,
  read_rpc_frame_limited, write_rpc_frame,
};
use memento_hash::NodeId;
use quepaxa_io::{Slot, Snapshot, SnapshotMeta};

use super::SnapStreamCfg;
use crate::{
  codec::from_wire_voter_cfg,
  error::{DriverErr, DriverResult},
  proto::{
    ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, M_SNAP_STREAM, SVC_WITNESS, SnapChunkMsg, SnapCreditMsg,
    SnapEndMsg, SnapStreamMeta, SnapStreamReq,
  },
  snap_budget::{SnapBudget, SnapBudgetGuard},
  spool::SnapSpoolStore,
};

const MAX_SNAP_META_FRAME_BYTES: usize = 64 * 1024;
const SNAP_CHUNK_FRAME_OVERHEAD: usize = 4096;
const SNAP_CANCEL_TIMEOUT: Duration = Duration::from_millis(100);

/// Receiver-side verified snapshot returned either inline (small) or via a bounded spool reader.
pub(crate) enum PulledSnapshot<R> {
  Inline(Snapshot),
  Spooled { meta: SnapshotMeta, reader: R },
}

pub(crate) struct SnapPullCtx<'a, S: SnapSpoolStore> {
  pub(crate) budget: &'a SnapBudget,
  pub(crate) spool_store: &'a S,
  pub(crate) cleanup_errs: &'a Cell<u64>,
}

async fn cancel_snap_and_fail<C: RpcConn, T>(
  client: &ConnRpcClient<C>,
  stream: &mut C::Stream,
  call_budget: &CallBudget,
  err: DriverErr,
) -> DriverResult<T> {
  let cancel_timeout = call_budget
    .remaining()
    .unwrap_or(SNAP_CANCEL_TIMEOUT)
    .max(SNAP_CANCEL_TIMEOUT);
  if let Ok(Err(cancel_err)) = timeout(
    cancel_timeout,
    client.cancel(stream, SVC_WITNESS, M_SNAP_STREAM),
  )
  .await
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
    return cancel_snap_and_fail(
      client,
      stream,
      call_budget,
      DriverErr::Rpc("snapshot timeout".into()),
    )
    .await;
  };
  match timeout(rem, fut).await {
    Ok(Ok(val)) => Ok(val),
    Ok(Err(err)) => cancel_snap_and_fail(client, stream, call_budget, err).await,
    Err(_elapsed) => {
      cancel_snap_and_fail(
        client,
        stream,
        call_budget,
        DriverErr::Rpc("snapshot timeout".into()),
      )
      .await
    }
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
  let Some(req_rem) = call_budget.remaining() else {
    return Err(DriverErr::Rpc("snapshot timeout".into()));
  };
  match timeout(
    req_rem,
    write_rpc_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, req_payload)
        .with_timeout_ms(Some(rem_ms)),
      false,
    ),
  )
  .await
  {
    Ok(Ok(())) => {}
    Ok(Err(e)) => return Err(DriverErr::Rpc(e.to_string().into())),
    Err(_elapsed) => return Err(DriverErr::Rpc("snapshot timeout".into())),
  }

  let meta_limit =
    MAX_SNAP_META_FRAME_BYTES.max(chunk_byte.saturating_add(SNAP_CHUNK_FRAME_OVERHEAD));
  let meta_frame = match read_snap_frame(&mut stream, &call_budget, meta_limit).await {
    Ok(f) => f,
    Err(err) => return cancel_snap_and_fail(client, &mut stream, &call_budget, err).await,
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
        return cancel_snap_and_fail(
          client,
          &mut stream,
          &call_budget,
          DriverErr::Rpc(e.to_string().into()),
        )
        .await;
      }
    },
    _ => {
      return cancel_snap_and_fail(
        client,
        &mut stream,
        &call_budget,
        DriverErr::Rpc("unexpected snapshot meta frame".into()),
      )
      .await;
    }
  };

  if meta.through_slot < min_slot.0 {
    return cancel_snap_and_fail(client, &mut stream, &call_budget, DriverErr::NoSnapshot).await;
  }
  let Ok(total_bytes) = usize::try_from(meta.total_bytes) else {
    return cancel_snap_and_fail(
      client,
      &mut stream,
      &call_budget,
      DriverErr::SnapshotBudgetExceeded,
    )
    .await;
  };
  if total_bytes > cfg.max_total_bytes
    || meta.chunk_byte == 0
    || meta.chunk_byte as usize > budget.max_bytes()
  {
    return cancel_snap_and_fail(
      client,
      &mut stream,
      &call_budget,
      DriverErr::SnapshotBudgetExceeded,
    )
    .await;
  }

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
      cancel_snap_and_fail(client, &mut stream, &call_budget, err).await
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
    Err(_elapsed) => Err(PullBodyErr::Stream(DriverErr::Rpc(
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

  let max_frame_bytes = (meta.chunk_byte as usize).saturating_add(SNAP_CHUNK_FRAME_OVERHEAD);

  loop {
    let frame = read_snap_frame(stream, call_budget, max_frame_bytes)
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
          let Some(rem) = call_budget.remaining() else {
            return Err(PullBodyErr::Stream(DriverErr::Rpc(
              "snapshot timeout".into(),
            )));
          };
          match timeout(rem, write_rpc_frame(stream, &credit_frame, false)).await {
            Ok(Ok(())) => {}
            Ok(Err(RpcErr::Canceled | RpcErr::Closed)) => {}
            Ok(Err(err)) => {
              return Err(PullBodyErr::Stream(DriverErr::Rpc(err.to_string().into())));
            }
            Err(_elapsed) => {
              return Err(PullBodyErr::Stream(DriverErr::Rpc(
                "snapshot timeout".into(),
              )));
            }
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
            Err(err) => {
              spool_store.drain_pending_unlinks(cleanup_errs).await;
              return Err(PullBodyErr::Stream(err));
            }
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
  max_payload_bytes: usize,
) -> DriverResult<RpcFrame> {
  let Some(rem) = budget.remaining() else {
    return Err(DriverErr::Rpc("snapshot timeout".into()));
  };
  match timeout(rem, read_rpc_frame_limited(stream, max_payload_bytes)).await {
    Ok(Ok(Some(frame))) => Ok(frame),
    Ok(Ok(None)) => Err(DriverErr::Rpc("snapshot stream closed early".into())),
    Ok(Err(err)) => Err(DriverErr::Rpc(err.to_string().into())),
    Err(_elapsed) => Err(DriverErr::Rpc("snapshot timeout".into())),
  }
}
