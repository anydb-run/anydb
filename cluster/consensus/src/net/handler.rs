//! Inbound `hio_rpc` handler for witness envelopes and budgeted snapshot streams.

use std::{
  future::poll_fn,
  pin::pin,
  rc::Rc,
  task::Poll,
};

use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin, IdemOutcome, MsgKind, RpcErr, RpcFrame,
  RpcHandler, RpcResult, decode_msg, encode_msg, send_err, write_frame,
};
use hio_trait::UdpDriver;
use memento_hash::NodeId;
use quepaxa_io::Envelope;

use crate::{
  error::DriverResult,
  net::NodeInner,
  proto::{
    ERR_BAD_REQUEST, ERR_WITNESS_INTERNAL, EnvelopeAck, EnvelopeMsg, M_ENVELOPE, M_SNAP_STREAM,
    SVC_WITNESS, envelope_from_wire,
  },
  snap::{parse_snap_req, serve_snap_stream},
  store::DurableLog,
};

pub(super) struct WitnessRpcHandler<D: UdpDriver, L: DurableLog> {
  pub(super) inner: Rc<NodeInner<D, L>>,
}

impl<D: UdpDriver, L: DurableLog> Clone for WitnessRpcHandler<D, L> {
  fn clone(&self) -> Self {
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<D: UdpDriver + 'static, L: DurableLog + 'static> RpcHandler<D> for WitnessRpcHandler<D, L> {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    if first.service_id != SVC_WITNESS {
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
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
        let snap = if self.inner.is_blocked(NodeId(req.from_node)) {
          None
        } else {
          self.inner.driver.borrow().last_snapshot().cloned()
        };
        let sent = serve_snap_stream(
          &ctx,
          snap,
          req,
          self.inner.cfg.snap_stream_cfg(),
          &self.inner.snap_budget,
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
      _ => send_err(
        &mut stream,
        SVC_WITNESS,
        first.method_id,
        ERR_BAD_REQUEST,
        "unknown witness method",
      )
      .await,
    }
  }
}

async fn handle_envelope<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: &Rc<NodeInner<D, L>>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream: &mut PlainStream<D>,
) -> RpcResult<()> {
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
        let mut w = pin!(waiter);
        let mut c = pin!(ctx.cancelled());
        let waited = poll_fn(|cx| {
          if let Poll::Ready(out) = w.as_mut().poll(cx) {
            return Poll::Ready(Some(out));
          }
          if c.as_mut().poll(cx).is_ready() {
            return Poll::Ready(None);
          }
          Poll::Pending
        })
        .await;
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
        match execute_deliver(inner, env) {
          Ok(ack) => {
            let encoded = encode_msg(&ack)?;
            guard.commit(IdemOutcome::Ok(encoded));
            ack
          }
          Err(err) => {
            drop(guard);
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
    }
  } else {
    match execute_deliver(inner, env) {
      Ok(ack) => ack,
      Err(err) => {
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

  let payload = encode_msg(&ack)?;
  write_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, payload),
    true,
  )
  .await
}

fn execute_deliver<D: UdpDriver + 'static, L: DurableLog + 'static>(
  inner: &Rc<NodeInner<D, L>>,
  env: Envelope,
) -> DriverResult<EnvelopeAck> {
  let next_commit = inner.driver.borrow().next_commit_slot().0;
  if inner.dedup.borrow_mut().check_and_insert(&env, next_commit) {
    inner.update_stats(|s| {
      s.semantic_dedup_hits = s.semantic_dedup_hits.saturating_add(1);
    });
    return Ok(EnvelopeAck {
      ok: true,
      deduplicated: true,
    });
  }
  let out = inner.driver.borrow_mut().deliver(env)?;
  inner.update_stats(|s| {
    s.recv_envelopes = s.recv_envelopes.saturating_add(1);
  });
  inner.apply_step_out(out);
  Ok(EnvelopeAck {
    ok: true,
    deduplicated: false,
  })
}
