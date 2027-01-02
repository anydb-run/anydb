//! Inbound `hio_rpc` handler for witness envelopes and budgeted snapshot streams.

use std::{
  future::{Future, poll_fn},
  pin::{Pin, pin},
  rc::Rc,
  task::Poll,
};

use hio_exec::{Either, select};
use hio_quic_plain::{PlainConn, PlainStream};
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, IdemBegin, IdemOutcome, IdemTable,
  MsgKind, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcStream, StreamRpcHandler,
  decode_msg, encode_msg, send_rpc_err, write_rpc_frame,
};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{Action, Envelope, FIRST_STEP, MAX_STEP, Msg, Replica};

use crate::{
  dedup::EnvelopeDedup,
  driver::StoredSnapshot,
  error::{DriverErr, DriverResult},
  net::NodeInner,
  proto::{
    ERR_BAD_REQUEST, ERR_WITNESS_INTERNAL, EnvelopeAck, EnvelopeMsg, M_ENVELOPE, M_SNAP_STREAM,
    SVC_WITNESS, envelope_from_wire,
  },
  snap::{ServeSnap, parse_snap_req, serve_snap_stream},
  store::{DurableLog, SnapPayloadStore},
};

/// Boxed `!Send` future returned by [`WitnessStreamExtHandler::handle`].
pub type ExtHandlerFut<'a> = Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>>;

/// Transport-agnostic extension RPC handler multiplexed onto [`super::WitnessNode`].
pub trait WitnessStreamExtHandler<St: RpcStream> {
  /// Returns `true` when this handler serves `service_id`.
  fn handles(&self, service_id: u32) -> bool;

  /// Handles one inbound RPC stream for a service accepted by [`Self::handles`].
  fn handle<'a>(&'a self, ctx: CallCtx, first: RpcFrame, stream: St) -> ExtHandlerFut<'a>;
}

pub(super) struct WitnessRpcHandler<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static = PlainConn<D>,
> {
  inner: Rc<NodeInner<D, L, C>>,
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>
  WitnessRpcHandler<D, L, C>
{
  pub(super) fn new(inner: Rc<NodeInner<D, L, C>>) -> Self {
    inner.enter_rpc_handler();
    Self { inner }
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Clone
  for WitnessRpcHandler<D, L, C>
{
  fn clone(&self) -> Self {
    Self::new(Rc::clone(&self.inner))
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static> Drop
  for WitnessRpcHandler<D, L, C>
{
  fn drop(&mut self) {
    self.inner.leave_rpc_handler();
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>
  StreamRpcHandler<C::Stream> for WitnessRpcHandler<D, L, C>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, mut stream: C::Stream) -> RpcResult<()> {
    if first.service_id != SVC_WITNESS {
      let ext = self.inner.stream_ext_handler.borrow().clone();
      if let Some(handler) = ext
        && handler.handles(first.service_id)
      {
        return handler.handle(ctx, first, stream).await;
      }
      return send_rpc_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    if self.inner.closed.get() {
      return send_rpc_err(
        &mut stream,
        SVC_WITNESS,
        first.method_id,
        ERR_WITNESS_INTERNAL,
        "witness node closed",
      )
      .await;
    }
    if let Err(err) = ctx.check() {
      let (code, msg) = match err {
        RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
        _ => (ERR_CANCELED, "request canceled"),
      };
      return send_rpc_err(&mut stream, SVC_WITNESS, first.method_id, code, msg).await;
    }

    match first.method_id {
      M_SNAP_STREAM => {
        let req = match parse_snap_req(&first) {
          Ok(r) => r,
          Err((code, msg)) => {
            return send_rpc_err(&mut stream, SVC_WITNESS, M_SNAP_STREAM, code, &msg).await;
          }
        };
        let from_node = NodeId(req.from_node);
        if from_node == self.inner.self_id || !self.inner.peers.borrow().contains_key(&from_node) {
          return send_rpc_err(
            &mut stream,
            SVC_WITNESS,
            M_SNAP_STREAM,
            ERR_BAD_REQUEST,
            "unknown witness snapshot requester",
          )
          .await;
        }
        let stored = if self.inner.is_blocked(from_node) {
          None
        } else {
          self.inner.last_snapshot.borrow().clone()
        };
        let (snap, _snap_pin) = match stored {
          None => (None, None),
          Some(StoredSnapshot::Inline(s)) => (Some(ServeSnap::Inline(s)), None),
          Some(StoredSnapshot::External { epoch, meta }) => {
            let pin = self.inner.pin_snap_epoch(epoch);
            match self.inner.snap_store.open_reader(epoch).await {
              Ok(reader) => (Some(ServeSnap::External { meta, reader }), Some(pin)),
              Err(err) => {
                drop(pin);
                return send_rpc_err(
                  &mut stream,
                  SVC_WITNESS,
                  M_SNAP_STREAM,
                  ERR_WITNESS_INTERNAL,
                  &err.to_string(),
                )
                .await;
              }
            }
          }
        };
        let sent = serve_snap_stream(
          &ctx,
          snap,
          req,
          self.inner.cfg.snap_stream_cfg(),
          &self.inner.snap_send_budget,
          &mut stream,
        )
        .await?;
        if sent > 0 {
          self.inner.update_stats(|s| {
            s.snap_sent_chunks = s.snap_sent_chunks.saturating_add(sent);
          });
        }
        Ok(())
      }
      M_ENVELOPE => handle_envelope(&self.inner, &ctx, &first, &mut stream).await,
      _ => {
        send_rpc_err(
          &mut stream,
          SVC_WITNESS,
          first.method_id,
          ERR_BAD_REQUEST,
          "unknown witness method",
        )
        .await
      }
    }
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> RpcHandler<D>
  for WitnessRpcHandler<D, L, PlainConn<D>>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: PlainStream<D>) -> RpcResult<()> {
    <Self as StreamRpcHandler<PlainStream<D>>>::handle(self, ctx, first, stream).await
  }
}

fn validate_envelope<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &NodeInner<D, L, C>,
  env: &Envelope,
) -> Result<(), &'static str> {
  if env.to != inner.self_id {
    return Err("envelope destination does not match local witness id");
  }
  if env.from == inner.self_id || !inner.peers.borrow().contains_key(&env.from) {
    return Err("unknown or self witness sender");
  }
  match &env.msg {
    Msg::Heartbeat { sender, .. } if *sender != env.from => {
      Err("heartbeat sender mismatches envelope origin")
    }
    Msg::RecordReq { step, .. } if !(FIRST_STEP..=MAX_STEP).contains(step) => {
      Err("record request step out of bounds")
    }
    Msg::RecordReply {
      req_step, summary, ..
    } if !(FIRST_STEP..=MAX_STEP).contains(req_step)
      || !(FIRST_STEP..=MAX_STEP).contains(&summary.step) =>
    {
      Err("record reply step out of bounds")
    }
    _ => Ok(()),
  }
}

async fn handle_envelope<
  D: UdpDriver + 'static,
  L: DurableLog + 'static,
  C: RpcConn + 'static,
  St: RpcStream,
>(
  inner: &Rc<NodeInner<D, L, C>>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream: &mut St,
) -> RpcResult<()> {
  if first.kind != MsgKind::UnaryReq {
    return send_rpc_err(
      stream,
      SVC_WITNESS,
      M_ENVELOPE,
      ERR_BAD_REQUEST,
      "envelope expects UnaryReq frame",
    )
    .await;
  }
  let wire: EnvelopeMsg = match decode_msg(&first.payload) {
    Ok(m) => m,
    Err(err) => {
      return send_rpc_err(
        stream,
        SVC_WITNESS,
        M_ENVELOPE,
        ERR_BAD_REQUEST,
        &err.to_string(),
      )
      .await;
    }
  };
  let env = envelope_from_wire(wire);
  if let Err(reason) = validate_envelope(inner, &env) {
    return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, ERR_BAD_REQUEST, reason).await;
  }
  if inner.is_blocked(env.from) {
    let payload = encode_msg(&EnvelopeAck {
      ok: false,
      deduplicated: false,
    })?;
    return write_rpc_frame(
      stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload),
      true,
    )
    .await;
  }

  let ack = if let Some(idem_key) = ctx.idem_key() {
    let sender_idem = inner
      .idem
      .borrow_mut()
      .entry(env.from)
      .or_insert_with(|| IdemTable::new(inner.cfg.idem_cap, inner.cfg.idem_ttl))
      .clone();
    match sender_idem.begin(idem_key) {
      IdemBegin::Cached(IdemOutcome::Ok(_)) => {
        inner.update_stats(|s| {
          s.rpc_dedup_hits = s.rpc_dedup_hits.saturating_add(1);
        });
        EnvelopeAck {
          ok: true,
          deduplicated: true,
        }
      }
      IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
        return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, code, &msg).await;
      }
      IdemBegin::InFlight(waiter) => {
        let waited = match select(waiter.wait(), ctx.cancelled()).await {
          Either::Left(out) => Some(out),
          Either::Right(()) => None,
        };
        match waited {
          Some(Some(IdemOutcome::Ok(_))) => EnvelopeAck {
            ok: true,
            deduplicated: true,
          },
          Some(Some(IdemOutcome::Err { code, msg })) => {
            return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, code, &msg).await;
          }
          Some(None) => {
            return send_rpc_err(
              stream,
              SVC_WITNESS,
              M_ENVELOPE,
              ERR_WITNESS_INTERNAL,
              "in-flight envelope aborted",
            )
            .await;
          }
          None => {
            return send_rpc_err(
              stream,
              SVC_WITNESS,
              M_ENVELOPE,
              ERR_CANCELED,
              "request canceled",
            )
            .await;
          }
        }
      }
      IdemBegin::Execute(guard) => {
        if let Err(err) = ctx.check() {
          let (code, msg) = match err {
            RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
            _ => (ERR_CANCELED, "request canceled"),
          };
          return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
        }
        match execute_deliver(inner, ctx, env).await {
          Ok(ack) => {
            if inner.closed.get() {
              drop(guard);
              return send_rpc_err(
                stream,
                SVC_WITNESS,
                M_ENVELOPE,
                ERR_WITNESS_INTERNAL,
                "witness node closed",
              )
              .await;
            }
            let encoded = encode_msg(&ack)?;
            guard.commit(IdemOutcome::Ok(encoded));
            ack
          }
          Err(err) => {
            drop(guard);
            if let Err(ctx_err) = ctx.check() {
              let (code, msg) = match ctx_err {
                RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
                _ => (ERR_CANCELED, "request canceled"),
              };
              return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
            }
            return send_rpc_err(
              stream,
              SVC_WITNESS,
              M_ENVELOPE,
              ERR_WITNESS_INTERNAL,
              &err.to_string(),
            )
            .await;
          }
        }
      }
      IdemBegin::Full => {
        return send_rpc_err(
          stream,
          SVC_WITNESS,
          M_ENVELOPE,
          ERR_OVERLOADED,
          "idempotency table full",
        )
        .await;
      }
    }
  } else {
    match execute_deliver(inner, ctx, env).await {
      Ok(ack) => ack,
      Err(err) => {
        if let Err(ctx_err) = ctx.check() {
          let (code, msg) = match ctx_err {
            RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
            _ => (ERR_CANCELED, "request canceled"),
          };
          return send_rpc_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
        }
        return send_rpc_err(
          stream,
          SVC_WITNESS,
          M_ENVELOPE,
          ERR_WITNESS_INTERNAL,
          &err.to_string(),
        )
        .await;
      }
    }
  };

  if inner.closed.get() {
    return send_rpc_err(
      stream,
      SVC_WITNESS,
      M_ENVELOPE,
      ERR_WITNESS_INTERNAL,
      "witness node closed",
    )
    .await;
  }
  let payload = encode_msg(&ack)?;
  write_rpc_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload),
    true,
  )
  .await
}

async fn execute_deliver<D: UdpDriver + 'static, L: DurableLog + 'static, C: RpcConn + 'static>(
  inner: &Rc<NodeInner<D, L, C>>,
  ctx: &CallCtx,
  env: Envelope,
) -> DriverResult<EnvelopeAck> {
  if inner.closed.get() {
    return Err(DriverErr::Closed);
  }
  let next_commit = inner.replica.borrow().next_commit_slot().0;
  if inner.dedup.borrow().is_dup(&env, next_commit) {
    inner.update_stats(|s| {
      s.semantic_dedup_hits = s.semantic_dedup_hits.saturating_add(1);
    });
    return Ok(EnvelopeAck {
      ok: true,
      deduplicated: true,
    });
  }
  let (needs_persist, can_defer_reconfig) = {
    let rep = inner.replica.borrow();
    (
      rep.needs_persist_for_env(&env.msg),
      Replica::can_defer_reconfig_for_env(&env.msg),
    )
  };
  let (mut permit, drive_reconfig) = if !needs_persist {
    (None, false)
  } else if can_defer_reconfig {
    let permit = inner.try_acquire_persist_permit();
    let drive = permit.is_some();
    (permit, drive)
  } else {
    let mut acq = pin!(inner.acquire_persist_permit());
    let mut canc = pin!(ctx.cancelled());
    let res = poll_fn(|cx| {
      if let Poll::Ready(r) = acq.as_mut().poll(cx) {
        return Poll::Ready(Some(r));
      }
      if canc.as_mut().poll(cx).is_ready() {
        return Poll::Ready(None);
      }
      Poll::Pending
    })
    .await;
    match res {
      Some(Ok(p)) => (Some(p), true),
      Some(Err(err)) => return Err(err),
      None => return Err(DriverErr::Rpc("request canceled".into())),
    }
  };
  if inner.closed.get() {
    return Err(DriverErr::Closed);
  }
  let next_commit = inner.replica.borrow().next_commit_slot().0;
  if inner.dedup.borrow().is_dup(&env, next_commit) {
    inner.update_stats(|s| {
      s.semantic_dedup_hits = s.semantic_dedup_hits.saturating_add(1);
    });
    return Ok(EnvelopeAck {
      ok: true,
      deduplicated: true,
    });
  }
  let decided_req = match &env.msg {
    Msg::Decided { slot, proposal } => Some((*slot, proposal.key)),
    _ => None,
  };
  let is_heartbeat = matches!(env.msg, Msg::Heartbeat { .. });
  let mut dedup_key = EnvelopeDedup::pending_key(&env, next_commit);
  let waiter = {
    let actions = inner.replica.borrow_mut().step_env(env, drive_reconfig)?;
    let has_persist_act = actions
      .iter()
      .any(|act| matches!(act, Action::Persist { .. }));
    let mut has_catchup_req = false;
    let mut has_dropped = false;
    let mut has_progress = false;
    for act in &actions {
      match act {
        Action::Send(sent) if matches!(sent.msg, Msg::CatchUpReq { .. }) => {
          has_catchup_req = true;
        }
        Action::Persist { then, .. } => {
          has_progress = true;
          if then.iter().any(|e| matches!(e.msg, Msg::CatchUpReq { .. })) {
            has_catchup_req = true;
          }
        }
        Action::Commit { .. } => {
          has_progress = true;
        }
        Action::Dropped { .. } => {
          has_dropped = true;
        }
        _ => {}
      }
    }
    // Wait behind in-flight persistence when a concurrent `Decided` matches an
    // already-accepted but not yet durable slot.
    let needs_barrier = !has_persist_act
      && !has_catchup_req
      && !has_dropped
      && decided_req.is_some_and(|(slot, prop_key)| {
        let rep = inner.replica.borrow();
        !rep.is_fenced()
          && rep.decided_shared(slot).is_some_and(|d| d.key == prop_key)
          && inner.has_unpersisted_slot(slot)
      });
    if needs_barrier {
      has_progress = true;
    }
    if dedup_key.is_some() && (has_catchup_req || has_dropped || !has_progress) {
      dedup_key = None;
    }
    inner.update_stats(|s| {
      s.recv_envelopes = s.recv_envelopes.saturating_add(1);
    });
    if needs_barrier {
      let action_waiter = inner.apply_actions(actions, Vec::new());
      let barrier_waiter = permit.take().map(|p| inner.enqueue_persist_barrier(p));
      action_waiter.or(barrier_waiter)
    } else {
      inner.apply_actions(actions, permit.into_iter().collect())
    }
  };
  if !is_heartbeat {
    inner.wake_tick();
  }
  if let Some(w) = waiter {
    w.wait().await?;
  }
  if inner.closed.get() {
    return Err(DriverErr::Closed);
  }
  if let Some(key) = dedup_key {
    let confirmed_next_commit = inner.replica.borrow().next_commit_slot().0;
    inner
      .dedup
      .borrow_mut()
      .record_key(key, confirmed_next_commit);
  }
  Ok(EnvelopeAck {
    ok: true,
    deduplicated: false,
  })
}
