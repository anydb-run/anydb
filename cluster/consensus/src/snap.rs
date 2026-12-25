//! Byte-budgeted chunked snapshot streaming over `hio_rpc` bidirectional streams.

use std::{
  cell::{Cell, RefCell},
  pin::pin,
  rc::Rc,
  time::Duration,
};

use hio::{Either, select, time::timeout};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallBudget, CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, MsgKind, RpcClient, RpcErr, RpcFrame,
  RpcResult, decode_msg, encode_msg, read_frame, send_err, write_frame,
};
use hio_sync::Notify;
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{Slot, Snapshot, crc32};

use crate::{
  codec::{from_wire_voter_cfg, to_wire_voter_cfg},
  error::{DriverErr, DriverResult},
  proto::{
    ERR_BAD_REQUEST, ERR_NO_SNAPSHOT, ERR_SNAPSHOT_BUDGET, ERR_WITNESS_INTERNAL, M_SNAP_STREAM,
    SVC_WITNESS, SnapChunkMsg, SnapChunkSend, SnapCreditMsg, SnapEndMsg, SnapStreamMeta,
    SnapStreamReq,
  },
  spool::SnapSpoolStore,
};

struct SnapBudgetInner {
  max_bytes: usize,
  in_use: usize,
  committed_bytes: usize,
  waiting_admissions: usize,
  peak_bytes: usize,
  closed: bool,
}

/// Single-core byte budget enforcing bounded memory across concurrent snapshot streams.
#[derive(Clone)]
pub struct SnapBudget {
  inner: Rc<RefCell<SnapBudgetInner>>,
  chunk_notify: Rc<Notify>,
  admission_notify: Rc<Notify>,
}

impl SnapBudget {
  /// Creates a snapshot queue budget capped at `max_bytes` (clamped to at least 1 byte).
  pub fn new(max_bytes: usize) -> Self {
    Self {
      inner: Rc::new(RefCell::new(SnapBudgetInner {
        max_bytes: max_bytes.max(1),
        in_use: 0,
        committed_bytes: 0,
        waiting_admissions: 0,
        peak_bytes: 0,
        closed: false,
      })),
      chunk_notify: Rc::new(Notify::new()),
      admission_notify: Rc::new(Notify::new()),
    }
  }

  /// Configured maximum simultaneous in-flight snapshot bytes.
  pub fn max_bytes(&self) -> usize {
    self.inner.borrow().max_bytes
  }

  /// Currently reserved snapshot bytes.
  pub fn in_use(&self) -> usize {
    self.inner.borrow().in_use
  }

  /// Peak simultaneously reserved snapshot bytes observed since creation.
  pub fn peak_bytes(&self) -> usize {
    self.inner.borrow().peak_bytes
  }

  /// Closes the budget and wakes all waiting tasks.
  pub fn close(&self) {
    self.inner.borrow_mut().closed = true;
    self.chunk_notify.notify_waiter_li();
    self.admission_notify.notify_waiter_li();
  }

  async fn acquire_chunk_inner(&self, bytes: usize, has_admission: bool) -> DriverResult<SnapBudgetGuard> {
    if bytes == 0 {
      return Ok(SnapBudgetGuard {
        budget: self.clone(),
        held: 0,
      });
    }
    if bytes > self.max_bytes() {
      return Err(DriverErr::SnapshotBudgetExceeded);
    }
    loop {
      let wake_admission = {
        let mut st = self.inner.borrow_mut();
        if st.closed {
          return Err(DriverErr::Closed);
        }
        let blocked_by_admission = !has_admission
          && st.waiting_admissions > 0
          && (st.in_use == 0 || st.in_use.max(st.committed_bytes).saturating_add(bytes) > st.max_bytes);
        if !blocked_by_admission && st.in_use.saturating_add(bytes) <= st.max_bytes {
          st.in_use = st.in_use.saturating_add(bytes);
          if st.in_use > st.peak_bytes {
            st.peak_bytes = st.in_use;
          }
          return Ok(SnapBudgetGuard {
            budget: self.clone(),
            held: bytes,
          });
        }
        !has_admission && st.waiting_admissions > 0 && st.in_use == 0
      };
      let mut fut = pin!(self.chunk_notify.notified());
      fut.as_mut().enable();
      if wake_admission {
        self.admission_notify.notify_one();
      }
      fut.await;
    }
  }

  /// Reserves `bytes` from the budget for an unadmitted chunk, yielding priority to queued
  /// stream admissions when headroom is contended.
  pub(crate) async fn acquire(&self, bytes: usize) -> DriverResult<SnapBudgetGuard> {
    self.acquire_chunk_inner(bytes, false).await
  }

  /// Reserves `bytes` for a chunk belonging to a stream already holding [`SnapAdmissionGuard`].
  pub(crate) async fn acquire_admitted(&self, bytes: usize) -> DriverResult<SnapBudgetGuard> {
    self.acquire_chunk_inner(bytes, true).await
  }

  /// Reserves stream-level admission headroom so concurrent multi-chunk in-memory pulls
  /// cannot deadlock waiting on partially filled queue capacity.
  pub(crate) async fn acquire_stream_admission(
    &self,
    bytes: usize,
  ) -> DriverResult<SnapAdmissionGuard> {
    if bytes == 0 {
      return Ok(SnapAdmissionGuard {
        budget: self.clone(),
        reserved: 0,
      });
    }
    if bytes > self.max_bytes() {
      return Err(DriverErr::SnapshotBudgetExceeded);
    }
    struct WaitingAdmissionGuard<'a>(&'a RefCell<SnapBudgetInner>, bool);
    impl Drop for WaitingAdmissionGuard<'_> {
      fn drop(&mut self) {
        if self.1 {
          let mut st = self.0.borrow_mut();
          st.waiting_admissions = st.waiting_admissions.saturating_sub(1);
        }
      }
    }
    let mut waiting = WaitingAdmissionGuard(&self.inner, false);
    loop {
      {
        let mut st = waiting.0.borrow_mut();
        if st.closed {
          return Err(DriverErr::Closed);
        }
        let effective = st.committed_bytes.max(st.in_use);
        if effective.saturating_add(bytes) <= st.max_bytes {
          st.committed_bytes = st.committed_bytes.saturating_add(bytes);
          return Ok(SnapAdmissionGuard {
            budget: self.clone(),
            reserved: bytes,
          });
        }
        if !waiting.1 {
          st.waiting_admissions = st.waiting_admissions.saturating_add(1);
          waiting.1 = true;
        }
      }
      let mut fut = pin!(self.admission_notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }

  fn release_admission(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    {
      let mut st = self.inner.borrow_mut();
      st.committed_bytes = st.committed_bytes.saturating_sub(bytes);
    }
    self.admission_notify.notify_one();
    self.chunk_notify.notify_waiter_li();
  }

  fn release(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    let has_waiting = {
      let mut st = self.inner.borrow_mut();
      st.in_use = st.in_use.saturating_sub(bytes);
      st.waiting_admissions > 0
    };
    if has_waiting {
      self.admission_notify.notify_one();
    }
    self.chunk_notify.notify_waiter_li();
  }
}

pub(crate) struct SnapAdmissionGuard {
  budget: SnapBudget,
  reserved: usize,
}

impl Drop for SnapAdmissionGuard {
  fn drop(&mut self) {
    if self.reserved > 0 {
      let n = self.reserved;
      self.reserved = 0;
      self.budget.release_admission(n);
    }
  }
}

pub(crate) struct SnapBudgetGuard {
  budget: SnapBudget,
  held: usize,
}

impl SnapBudgetGuard {
  pub(crate) fn empty(budget: &SnapBudget) -> Self {
    Self {
      budget: budget.clone(),
      held: 0,
    }
  }

  pub(crate) fn merge(&mut self, mut other: Self) {
    self.held = self.held.saturating_add(other.held);
    other.held = 0;
  }

  pub(crate) fn release_partial(&mut self, bytes: usize) {
    let drop_n = bytes.min(self.held);
    if drop_n > 0 {
      self.held -= drop_n;
      self.budget.release(drop_n);
    }
  }
}

impl Drop for SnapBudgetGuard {
  fn drop(&mut self) {
    if self.held > 0 {
      let n = self.held;
      self.held = 0;
      self.budget.release(n);
    }
  }
}

/// Snapshot streaming limits shared by sender and receiver.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SnapStreamCfg {
  pub(crate) chunk_byte: usize,
  pub(crate) max_queue_bytes: usize,
  pub(crate) max_total_bytes: usize,
  pub(crate) timeout: Duration,
}

async fn send_snap_err_and_fail<D: UdpDriver + 'static>(
  stream: &mut PlainStream<D>,
  code: u16,
  msg: &str,
  err: RpcErr,
) -> RpcResult<u64> {
  if let Err(send_io) = send_err(stream, SVC_WITNESS, M_SNAP_STREAM, code, msg).await
    && !matches!(send_io, RpcErr::Closed | RpcErr::Canceled)
  {
    return Err(send_io);
  }
  Err(err)
}

async fn cancel_snap_and_fail<D: UdpDriver + 'static, T>(
  client: &RpcClient<D>,
  stream: &mut PlainStream<D>,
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

/// Serves a snapshot stream with strict byte-budget and peer credit enforcement.
pub(crate) async fn serve_snap_stream<D: UdpDriver + 'static>(
  ctx: &CallCtx,
  snap: Option<Snapshot>,
  req: SnapStreamReq,
  cfg: SnapStreamCfg,
  budget: &SnapBudget,
  stream: &mut PlainStream<D>,
) -> RpcResult<u64> {
  if let Err(err) = ctx.check() {
    let (code, msg) = match err {
      RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
      _ => (ERR_CANCELED, "request canceled"),
    };
    return send_err(stream, SVC_WITNESS, M_SNAP_STREAM, code, msg)
      .await
      .map(|()| 0);
  }
  let Some(snap) = snap else {
    return send_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "no snapshot available",
    )
    .await
    .map(|()| 0);
  };
  if snap.through_slot.0 < req.min_slot || !snap.verify() {
    return send_err(
      stream,
      SVC_WITNESS,
      M_SNAP_STREAM,
      ERR_NO_SNAPSHOT,
      "snapshot does not satisfy min_slot",
    )
    .await
    .map(|()| 0);
  }
  if snap.state_byte.len() > cfg.max_total_bytes {
    return send_err(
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

  let meta = SnapStreamMeta {
    through_slot: snap.through_slot.0,
    total_bytes: snap.state_byte.len() as u64,
    crc32: snap.crc32,
    chunk_byte: chunk_byte as u32,
    voter_cfg: snap.voter_cfg.as_ref().map(to_wire_voter_cfg),
  };
  let meta_payload = encode_msg(&meta)?;
  write_frame(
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
  let deadline = ctx.remaining().unwrap_or(cfg.timeout);
  let call_budget = CallBudget::from_timeout(deadline);

  for chunk in snap.state_byte.chunks(chunk_byte) {
    if let Err(err) = ctx.check() {
      let (code, msg) = match err {
        RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
        _ => (ERR_CANCELED, "request canceled"),
      };
      return send_snap_err_and_fail(stream, code, msg, err).await;
    }

    // Wait for peer credit before reserving additional bytes on the stream.
    while avail_peer < chunk.len() {
      let Some(rem) = call_budget.remaining() else {
        return send_snap_err_and_fail(
          stream,
          ERR_DEADLINE_EXCEEDED,
          "snapshot stream timeout",
          RpcErr::Timeout,
        )
        .await;
      };
      let frame_res = timeout(rem, read_frame(stream)).await;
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
    let chunk_guard = match select(timeout(rem, budget.acquire(chunk.len())), ctx.cancelled()).await
    {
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

    let payload = encode_msg(&SnapChunkSend {
      seq,
      offset,
      data: chunk,
    })?;
    write_frame(
      stream,
      &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, payload),
      false,
    )
    .await?;
    avail_peer = avail_peer.saturating_sub(chunk.len());
    offset = offset.saturating_add(chunk.len() as u64);
    seq = seq.saturating_add(1);
  }

  let end_payload = encode_msg(&SnapEndMsg {
    total_bytes: snap.state_byte.len() as u64,
    chunk_cnt: seq,
    crc32: snap.crc32,
  })?;
  write_frame(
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
pub(crate) async fn fetch_snap_stream<D: UdpDriver + 'static, S: SnapSpoolStore>(
  client: &RpcClient<D>,
  self_id: NodeId,
  min_slot: Slot,
  cfg: SnapStreamCfg,
  ctx: SnapPullCtx<'_, S>,
) -> DriverResult<Snapshot> {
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
  write_frame(
    &mut stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_WITNESS, M_SNAP_STREAM, req_payload)
      .with_timeout_ms(Some(rem_ms)),
    false,
  )
  .await
  .map_err(|e| DriverErr::Rpc(e.to_string().into()))?;

  let meta_frame = read_snap_frame(&mut stream, &call_budget).await?;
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
    MsgKind::StreamItem => decode_msg::<SnapStreamMeta>(&meta_frame.payload)
      .map_err(|e| DriverErr::Rpc(e.to_string().into()))?,
    _ => return Err(DriverErr::Rpc("unexpected snapshot meta frame".into())),
  };

  if meta.through_slot < min_slot.0 {
    return cancel_snap_and_fail(client, &mut stream, DriverErr::NoSnapshot).await;
  }
  let total_bytes =
    usize::try_from(meta.total_bytes).map_err(|_| DriverErr::SnapshotBudgetExceeded)?;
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
    Some(budget.acquire_stream_admission(total_bytes).await?)
  } else {
    None
  };
  let mut state_byte = Vec::new();
  let mut spool: Option<S::File> = None;
  let mut total_guard = SnapBudgetGuard::empty(budget);
  let mut received_bytes = 0_usize;
  let mut expected_seq = 0_u64;
  let mut expected_off = 0_u64;

  loop {
    let frame = match read_snap_frame(&mut stream, &call_budget).await {
      Ok(f) => f,
      Err(err) => {
        cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
        return Err(err);
      }
    };
    match frame.kind {
      MsgKind::RespErr => {
        cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
        return Err(DriverErr::Rpc(
          String::from_utf8_lossy(&frame.payload).into_owned().into(),
        ));
      }
      MsgKind::StreamItem => {
        let chunk: SnapChunkMsg = match decode_msg(&frame.payload) {
          Ok(c) => c,
          Err(e) => {
            cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
            return Err(DriverErr::Rpc(e.to_string().into()));
          }
        };
        let chunk_len = chunk.data.len();
        if chunk_len == 0 {
          cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
          return cancel_snap_and_fail(
            client,
            &mut stream,
            DriverErr::CorruptRecord("empty snapshot chunk".into()),
          )
          .await;
        }
        if chunk.seq != expected_seq
          || chunk.offset != expected_off
          || chunk_len > meta.chunk_byte as usize
          || received_bytes.saturating_add(chunk_len) > total_bytes
        {
          cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
          return cancel_snap_and_fail(
            client,
            &mut stream,
            DriverErr::CorruptRecord("snapshot chunk bounds mismatch".into()),
          )
          .await;
        }

        let guard_res = if use_mem {
          budget.acquire_admitted(chunk_len).await
        } else {
          budget.acquire(chunk_len).await
        };
        let guard = match guard_res {
          Ok(g) => g,
          Err(err) => {
            cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
            return Err(err);
          }
        };
        if use_mem {
          total_guard.merge(guard);
          state_byte.extend_from_slice(&chunk.data);
        } else {
          let dst = match &mut spool {
            Some(s) => s,
            None => match spool_store.create_spool(total_bytes).await {
              Ok(created) => spool.insert(created),
              Err(err) => return Err(err),
            },
          };
          if let Err(err) = spool_store.write_chunk(dst, chunk.data).await {
            cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
            return Err(err);
          }
          drop(guard);
        }
        received_bytes = received_bytes.saturating_add(chunk_len);
        expected_seq = expected_seq.saturating_add(1);
        expected_off = expected_off.saturating_add(chunk_len as u64);

        // Replenish sender credit per chunk to prevent multi-peer budget deadlocks.
        let credit_payload = match encode_msg(&SnapCreditMsg {
          grant_bytes: chunk_len as u32,
        }) {
          Ok(p) => p,
          Err(e) => {
            cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
            return Err(DriverErr::Rpc(e.to_string().into()));
          }
        };
        if let Err(err) = write_frame(
          &mut stream,
          &RpcFrame::new(
            MsgKind::StreamItem,
            SVC_WITNESS,
            M_SNAP_STREAM,
            credit_payload,
          ),
          false,
        )
        .await
          && !matches!(err, RpcErr::Canceled)
        {
          cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
          return Err(DriverErr::Rpc(err.to_string().into()));
        }
      }
      MsgKind::StreamEnd => {
        let end: SnapEndMsg = match decode_msg(&frame.payload) {
          Ok(e) => e,
          Err(e) => {
            cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
            return Err(DriverErr::Rpc(e.to_string().into()));
          }
        };
        if end.total_bytes != received_bytes as u64
          || received_bytes != total_bytes
          || end.chunk_cnt != expected_seq
          || end.crc32 != meta.crc32
        {
          cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
          return Err(DriverErr::CorruptSnapshot);
        }
        let assembled = match spool.take() {
          Some(file) => spool_store.finish_read(file, cleanup_errs).await?,
          None => state_byte,
        };
        if crc32(&assembled) != meta.crc32 {
          return Err(DriverErr::CorruptSnapshot);
        }
        let voter_cfg = meta
          .voter_cfg
          .clone()
          .map(from_wire_voter_cfg)
          .transpose()
          .map_err(|_| DriverErr::CorruptSnapshot)?;
        let snap = Snapshot {
          through_slot: Slot(meta.through_slot),
          state_byte: assembled,
          crc32: meta.crc32,
          voter_cfg,
        };
        if !snap.verify() {
          return Err(DriverErr::CorruptSnapshot);
        }
        return Ok(snap);
      }
      _ => {
        cleanup_spool(spool_store, &mut spool, cleanup_errs).await;
        return Err(DriverErr::Rpc("unexpected snapshot stream frame".into()));
      }
    }
  }
}

async fn read_snap_frame<D: UdpDriver + 'static>(
  stream: &mut PlainStream<D>,
  budget: &CallBudget,
) -> DriverResult<RpcFrame> {
  let Some(rem) = budget.remaining() else {
    return Err(DriverErr::Rpc("snapshot timeout".into()));
  };
  match timeout(rem, read_frame(stream)).await {
    Ok(Ok(Some(frame))) => Ok(frame),
    Ok(Ok(None)) => Err(DriverErr::Rpc("snapshot stream closed early".into())),
    Ok(Err(err)) => Err(DriverErr::Rpc(err.to_string().into())),
    Err(_) => Err(DriverErr::Rpc("snapshot timeout".into())),
  }
}
