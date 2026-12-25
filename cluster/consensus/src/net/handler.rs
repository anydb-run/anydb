//! Inbound `hio_rpc` handler for witness envelopes and budgeted snapshot streams.

use std::{
  future::poll_fn,
  pin::{Pin, pin},
  rc::Rc,
  task::Poll,
};

use hio::{Either, select};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, IdemBegin, IdemOutcome, MsgKind,
  RpcErr, RpcFrame, RpcHandler, RpcResult, decode_msg, encode_msg, send_err, write_frame,
};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::{Envelope, FIRST_STEP, Input, MAX_STEP, Msg, VoterPhase};

use crate::{
  error::{DriverErr, DriverResult},
  net::NodeInner,
  proto::{
    ERR_BAD_REQUEST, ERR_WITNESS_INTERNAL, EnvelopeAck, EnvelopeMsg, M_ENVELOPE, M_SNAP_STREAM,
    SVC_WITNESS, envelope_from_wire,
  },
  snap::{parse_snap_req, serve_snap_stream},
  spool::SnapSpoolStore,
};

/// Boxed `!Send` future returned by [`WitnessExtHandler::handle`].
pub type ExtHandlerFut<'a> = Pin<Box<dyn Future<Output = RpcResult<()>> + 'a>>;

/// Extension RPC handler multiplexed onto [`super::WitnessNode`]'s `peer_listen + 2` server.
pub trait WitnessExtHandler<D: UdpDriver + 'static> {
  /// Returns `true` when this handler serves `service_id`.
  fn handles(&self, service_id: u32) -> bool;

  /// Handles one inbound RPC stream for a service accepted by [`Self::handles`].
  fn handle<'a>(
    &'a self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<D>,
  ) -> ExtHandlerFut<'a>;
}

pub(super) struct WitnessRpcHandler<D: UdpDriver, S: SnapSpoolStore> {
  pub(super) inner: Rc<NodeInner<D, S>>,
}

impl<D: UdpDriver, S: SnapSpoolStore> Clone for WitnessRpcHandler<D, S> {
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<D: UdpDriver + 'static, S: SnapSpoolStore> RpcHandler<D> for WitnessRpcHandler<D, S> {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    if first.service_id != SVC_WITNESS {
      let ext = self.inner.ext_handler.borrow().clone();
      if let Some(handler) = ext
        && handler.handles(first.service_id)
      {
        return handler.handle(ctx, first, stream).await;
      }
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    if self.inner.closed.get() {
      return send_err(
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
      return send_err(&mut stream, SVC_WITNESS, first.method_id, code, msg).await;
    }

    match first.method_id {
      M_SNAP_STREAM => {
        let req = match parse_snap_req(&first) {
          Ok(r) => r,
          Err((code, msg)) => {
            return send_err(&mut stream, SVC_WITNESS, M_SNAP_STREAM, code, &msg).await;
          }
        };
        let from_node = NodeId(req.from_node);
        if from_node == self.inner.self_id || !self.inner.peers.borrow().contains_key(&from_node) {
          return send_err(
            &mut stream,
            SVC_WITNESS,
            M_SNAP_STREAM,
            ERR_BAD_REQUEST,
            "unknown witness snapshot requester",
          )
          .await;
        }
        let snap = if self.inner.is_blocked(from_node) {
          None
        } else {
          self.inner.last_snapshot.borrow().clone()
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
        send_err(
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

fn validate_envelope<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &NodeInner<D, S>,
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
    Msg::HigherSlotReject {
      rejected_slot,
      higher_slot,
      ..
    } if *higher_slot <= *rejected_slot => {
      Err("higher slot reject must reference higher_slot > rejected_slot")
    }
    _ => Ok(()),
  }
}

async fn handle_envelope<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &Rc<NodeInner<D, S>>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream: &mut PlainStream<D>,
) -> RpcResult<()> {
  if first.kind != MsgKind::UnaryReq {
    return send_err(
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
      return send_err(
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
    return send_err(stream, SVC_WITNESS, M_ENVELOPE, ERR_BAD_REQUEST, reason).await;
  }
  if inner.is_blocked(env.from) {
    let payload = encode_msg(&EnvelopeAck {
      ok: false,
      deduplicated: false,
    })?;
    return write_frame(
      stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload),
      true,
    )
    .await;
  }

  let ack = if let Some(idem_key) = ctx.idem_key() {
    match inner.idem.begin(idem_key) {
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
        return send_err(stream, SVC_WITNESS, M_ENVELOPE, code, &msg).await;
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
            return send_err(stream, SVC_WITNESS, M_ENVELOPE, code, &msg).await;
          }
          Some(None) => {
            return send_err(
              stream,
              SVC_WITNESS,
              M_ENVELOPE,
              ERR_WITNESS_INTERNAL,
              "in-flight envelope aborted",
            )
            .await;
          }
          None => {
            return send_err(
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
          return send_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
        }
        match execute_deliver(inner, ctx, env).await {
          Ok(ack) => {
            if inner.closed.get() {
              drop(guard);
              return send_err(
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
              return send_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
            }
            return send_err(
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
        return send_err(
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
          return send_err(stream, SVC_WITNESS, M_ENVELOPE, code, msg).await;
        }
        return send_err(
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
    return send_err(
      stream,
      SVC_WITNESS,
      M_ENVELOPE,
      ERR_WITNESS_INTERNAL,
      "witness node closed",
    )
    .await;
  }
  let payload = encode_msg(&ack)?;
  write_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload),
    true,
  )
  .await
}

async fn execute_deliver<D: UdpDriver + 'static, S: SnapSpoolStore>(
  inner: &Rc<NodeInner<D, S>>,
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
  // Heartbeat and CatchUpReq never persist in steady single-voter state; bypass blocking permit
  // acquisition unless Joint config or non-voter reconfig is active.
  let can_bypass_blocking_permit =
    matches!(env.msg, Msg::Heartbeat { .. } | Msg::CatchUpReq { .. }) && {
      let rep = inner.replica.borrow();
      !matches!(rep.committed_cfg().phase, VoterPhase::Joint { .. })
        && inner.peers.borrow().keys().all(|p| rep.is_voter(*p))
        && rep.is_voter(inner.self_id)
    };
  let permit = if can_bypass_blocking_permit {
    inner.try_acquire_persist_permit()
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
      Some(Ok(p)) => Some(p),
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
  let env_for_dedup = env.clone();
  let waiter = {
    let actions = inner.replica.borrow_mut().step(Input::Msg(env))?;
    inner.update_stats(|s| {
      s.recv_envelopes = s.recv_envelopes.saturating_add(1);
    });
    inner.apply_actions(actions, permit.into_iter().collect())
  };
  if let Some(w) = waiter {
    w.wait().await?;
  }
  if inner.closed.get() {
    return Err(DriverErr::Closed);
  }
  let confirmed_next_commit = inner.replica.borrow().next_commit_slot().0;
  inner
    .dedup
    .borrow_mut()
    .record_confirmed(&env_for_dedup, confirmed_next_commit);
  Ok(EnvelopeAck {
    ok: true,
    deduplicated: false,
  })
}
