//! Tests for cancel-safe `hio_sync::Notify` waiting in stat flushes and reconnects.

mod support;

use core::{
  future::{Future, poll_fn},
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::Wake,
  time::Duration,
};

use anydb_obj_server::{ObjPeerConn, PeerObjClient, SVC_OBJ};
use anydb_spi_obj::{ObjKey, ObjStore};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, MsgKind, RpcFrame, RpcHandler, RpcResult, RpcServer, encode_msg, send_err, write_frame,
};
use support::bulk_peer;

/// Wire method id for `M_RECORD_STAT_DELTA` (private in `proto_pack`).
const M_RECORD_STAT_DELTA_WIRE: u32 = 22;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn endpoint(id: u8, timeout: Duration) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, id))
      .with_mode(PlainMode::Crc32c)
      .with_handshake_timeout(timeout),
  )
  .expect("loopback endpoint binds")
}

struct CountWake(AtomicUsize);

impl CountWake {
  fn new() -> Self {
    Self(AtomicUsize::new(0))
  }

  fn count(&self) -> usize {
    self.0.load(Ordering::SeqCst)
  }
}

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

fn count_waker() -> (Arc<CountWake>, Waker) {
  let counter = Arc::new(CountWake::new());
  let waker = Waker::from(Arc::clone(&counter));
  (counter, waker)
}

async fn wait_flag(flag: Rc<Cell<bool>>, wake: Rc<RefCell<Option<Waker>>>) {
  poll_fn(|cx| {
    if flag.get() {
      return Poll::Ready(());
    }
    *wake.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  })
  .await;
}

fn signal_flag(flag: &Rc<Cell<bool>>, wake: &Rc<RefCell<Option<Waker>>>) {
  flag.set(true);
  let waker = wake.borrow_mut().take();
  if let Some(waker) = waker {
    waker.wake();
  }
}

#[derive(Clone)]
struct StatGateHandler {
  entered: Rc<Cell<bool>>,
  entered_wake: Rc<RefCell<Option<Waker>>>,
  release: Rc<Cell<bool>>,
  release_wake: Rc<RefCell<Option<Waker>>>,
  requests: Rc<Cell<usize>>,
}

impl RpcHandler<PlatDriver> for StatGateHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.method_id != M_RECORD_STAT_DELTA_WIRE {
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unexpected test method",
      )
      .await;
    }
    self.requests.set(self.requests.get() + 1);
    signal_flag(&self.entered, &self.entered_wake);
    wait_flag(Rc::clone(&self.release), Rc::clone(&self.release_wake)).await;
    let payload = encode_msg(&())?;
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, first.method_id, payload),
      true,
    )
    .await
  }
}

#[hio::test]
async fn canceled_stat_waiter_is_not_woken_and_active_waiter_resumes() -> Result<(), Box<dyn Error>>
{
  let entered = Rc::new(Cell::new(false));
  let entered_wake = Rc::new(RefCell::new(None));
  let release = Rc::new(Cell::new(false));
  let release_wake = Rc::new(RefCell::new(None));
  let requests = Rc::new(Cell::new(0));
  let handler = StatGateHandler {
    entered: Rc::clone(&entered),
    entered_wake: Rc::clone(&entered_wake),
    release: Rc::clone(&release),
    release_wake: Rc::clone(&release_wake),
    requests: Rc::clone(&requests),
  };
  let server_ep = endpoint(71, Duration::from_millis(80));
  let addr = server_ep.local_addr()?;
  let server_task = spawn_local(async move {
    let _ = RpcServer::new(server_ep).serve(handler).await;
  });

  let cli_ep = endpoint(72, Duration::from_millis(80));
  let conn = cli_ep.connect(addr).await?;
  let client: PeerObjClient<PlatDriver> = bulk_peer(conn, 0, Duration::from_secs(5));
  let client = Rc::new(client);

  client.record_pack_stat_delta(7, 3);
  let leader_client = Rc::clone(&client);
  let leader_task = spawn_local(async move {
    leader_client.flush_stat_deltas().await;
  });
  wait_flag(Rc::clone(&entered), Rc::clone(&entered_wake)).await;
  assert_eq!(requests.get(), 1);

  let (canceled_count, canceled_waker) = count_waker();
  let mut canceled_cx = Context::from_waker(&canceled_waker);
  let mut canceled = Box::pin(client.flush_stat_deltas());
  assert!(canceled.as_mut().poll(&mut canceled_cx).is_pending());
  drop(canceled);

  let (active_count, active_waker) = count_waker();
  let mut active_cx = Context::from_waker(&active_waker);
  let mut active = Box::pin(client.flush_stat_deltas());
  assert!(active.as_mut().poll(&mut active_cx).is_pending());

  signal_flag(&release, &release_wake);

  let mut active_ready = false;
  for _ in 0..200 {
    if active.as_mut().poll(&mut active_cx).is_ready() {
      active_ready = true;
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(
    active_ready,
    "active stat waiter must wake and finish after flush release"
  );
  assert!(
    active_count.count() >= 1,
    "active stat waiter must receive a wakeup"
  );
  assert_eq!(
    canceled_count.count(),
    0,
    "canceled stat waiter waker must not remain queued"
  );

  drop(active);
  client.record_pack_stat_delta(1, 1);
  client.flush_stat_deltas().await;
  assert_eq!(requests.get(), 2);
  leader_task.cancel();
  server_task.cancel();
  Ok(())
}

#[hio::test]
async fn connect_flight_abort_wakes_active_waiter_only() -> Result<(), Box<dyn Error>> {
  let blackhole = UdpSocket::bind(loopback())?;
  let peer_addr = blackhole.local_addr()?;
  let cli_ep = Rc::new(endpoint(73, Duration::from_millis(100)));
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, peer_addr));
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));
  let key = ObjKey::parse("gv4/106/connect-wait")?;

  let leader_waker = Waker::noop();
  let mut leader_cx = Context::from_waker(leader_waker);
  let mut leader = Box::pin(client.head(&key));
  assert!(leader.as_mut().poll(&mut leader_cx).is_pending());

  let (canceled_count, canceled_waker) = count_waker();
  let mut canceled_cx = Context::from_waker(&canceled_waker);
  let mut canceled = Box::pin(client.head(&key));
  assert!(canceled.as_mut().poll(&mut canceled_cx).is_pending());
  drop(canceled);

  let (active_count, active_waker) = count_waker();
  let mut active_cx = Context::from_waker(&active_waker);
  let mut active = Box::pin(client.head(&key));
  assert!(active.as_mut().poll(&mut active_cx).is_pending());

  drop(leader);

  assert!(
    active_count.count() >= 1,
    "active connect waiter must receive a wakeup on flight abort"
  );
  assert_eq!(
    canceled_count.count(),
    0,
    "canceled connect waiter waker must not remain queued"
  );
  drop(active);
  Ok(())
}
