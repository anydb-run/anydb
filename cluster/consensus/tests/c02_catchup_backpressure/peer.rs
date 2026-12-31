//! RPC peers for testing catch-up backpressure and transport failures.

use std::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_cluster_consensus::{EnvelopeAck, EnvelopeMsg, M_ENVELOPE, SVC_WITNESS};
use anydb_mock_cluster::envelope_from_wire;
use hio::{JoinHandle, PlatDriver, spawn_local, time::sleep};
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, ERR_OVERLOADED, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, send_err, write_frame,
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

pub(super) struct MockPeer {
  pub(super) addr: SocketAddr,
  pub(super) pause_armed: Rc<Cell<bool>>,
  pub(super) entered_pause: Rc<Notify>,
  pub(super) release_pause: Rc<Notify>,
  pub(super) received: Rc<RefCell<Vec<Msg>>>,
  pub(super) task: JoinHandle<()>,
}

pub(super) fn spawn_mock_peer(ep: PlainEndpoint<PlatDriver>) -> MockPeer {
  let addr = ep.local_addr().unwrap();
  let pause_armed = Rc::new(Cell::new(false));
  let entered_pause = Rc::new(Notify::new());
  let release_pause = Rc::new(Notify::new());
  let received = Rc::new(RefCell::new(Vec::new()));
  let handler = CatchUpMockPeer {
    pause_armed: Rc::clone(&pause_armed),
    entered_pause: Rc::clone(&entered_pause),
    release_pause: Rc::clone(&release_pause),
    received: Rc::clone(&received),
  };
  let task = spawn_local(async move {
    let _ = RpcServer::new(ep).serve(handler).await;
  });
  MockPeer {
    addr,
    pause_armed,
    entered_pause,
    release_pause,
    received,
    task,
  }
}

pub(super) async fn wait_until(
  dl: Instant,
  step_ms: u64,
  msg: &str,
  mut cond: impl FnMut() -> bool,
) {
  while !cond() {
    assert!(Instant::now() < dl, "{msg}");
    sleep(Duration::from_millis(step_ms)).await;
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
