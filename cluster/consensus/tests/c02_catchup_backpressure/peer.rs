//! RPC peers for testing catch-up backpressure and transport failures.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_consensus::{EnvelopeAck, EnvelopeMsg, M_ENVELOPE, SVC_WITNESS};
use anydb_mock_cluster::envelope_from_wire;
use hio::{PlatDriver, time::sleep};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallCtx, ERR_OVERLOADED, MsgKind, RpcFrame, RpcHandler, RpcResult, decode_msg, encode_msg,
  send_err, write_frame,
};
use hio_sync::Notify;
use quepaxa_io::Msg;

#[derive(Clone)]
pub(super) struct CatchUpMockPeer {
  pub(super) pause_armed: Rc<Cell<bool>>,
  pub(super) entered_pause: Rc<Notify>,
  pub(super) release_pause: Rc<Notify>,
  pub(super) received: Rc<RefCell<Vec<Msg>>>,
}

impl RpcHandler<PlatDriver> for CatchUpMockPeer {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    let wire: EnvelopeMsg = decode_msg(&first.payload)?;
    let env = envelope_from_wire(wire);
    self.received.borrow_mut().push(env.msg);
    if self.pause_armed.replace(false) {
      self.entered_pause.notify_one();
      self.release_pause.notified().await;
    }
    let ack = encode_msg(&EnvelopeAck {
      ok: true,
      deduplicated: false,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}

#[derive(Clone)]
pub(super) struct ModePeerHandler {
  pub(super) mode: Rc<Cell<u8>>, // 0 = ERR_OVERLOADED, 1 = ack(ok=false), 2 = timeout delay, 3 = ok
  pub(super) delay_ms: u64,
  pub(super) hits: Rc<Cell<usize>>,
}

impl RpcHandler<PlatDriver> for ModePeerHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_ENVELOPE {
      return Ok(());
    }
    self.hits.set(self.hits.get() + 1);
    if self.mode.get() == 0 {
      return send_err(
        &mut stream,
        SVC_WITNESS,
        first.method_id,
        ERR_OVERLOADED,
        "busy",
      )
      .await;
    }
    if self.mode.get() == 2 {
      sleep(Duration::from_millis(self.delay_ms)).await;
    }
    let ack = encode_msg(&EnvelopeAck {
      ok: self.mode.get() != 1,
      deduplicated: false,
    })?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_WITNESS, M_ENVELOPE, ack),
      true,
    )
    .await
  }
}
