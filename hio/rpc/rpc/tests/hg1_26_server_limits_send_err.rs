//! Regression tests for `HG1_26`: bounding `spawn_conn_task` via `read_sem`
//! before spawning stream tasks and enforcing write timeouts without extra heap
//! allocation in `send_err`.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use hio_exec::{Executor, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_plain::{
  DcidRoute, PlainCfg, PlainEndpoint, PlainEndpointSet, PlainMode, PlainStream,
};
use hio_rpc::{
  CallCtx, FRAME_VER, MsgKind, RpcClient, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  RpcSetServer, ServerLimits, read_frame, send_err, write_frame,
};
use hio_trait::{DriverCfg, UdpDriver};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

struct NetGuard(Option<NetCore<PlatDriver>>);

impl Drop for NetGuard {
  fn drop(&mut self) {
    let prev = self.0.take();
    CURRENT_NET.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(Rc::clone(&driver));
  let prev = CURRENT_NET.with(|slot| slot.borrow_mut().replace(core));
  let _guard = NetGuard(prev);
  Executor::new(driver).block_on(Box::pin(fut))
}

fn current_net_core() -> NetCore<PlatDriver> {
  CURRENT_NET.with(|slot| {
    slot
      .borrow()
      .as_ref()
      .expect("current_net_core called outside run")
      .clone()
  })
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct CountingHandler {
  seen: Rc<Cell<usize>>,
}

impl<D: UdpDriver + 'static> RpcHandler<D> for CountingHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    self.seen.set(self.seen.get() + 1);
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

#[test]
fn hg1_26_read_sem_gates_spawn_before_stream_task_creation() {
  run(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("bind server endpoint");
    let addr = ep.local_addr().expect("server local addr");
    // read_cap = ((2 + 2) * 2).clamp(8, MAX_PERMIT) == 8.
    let head_timeout = Duration::from_millis(140);
    let srv = Rc::new(RpcServer::with_limits(
      ep,
      ServerLimits::default()
        .with_max_inflight_streams(2)
        .with_max_queued_streams(2)
        .with_head_timeout(head_timeout),
    ));
    let seen = Rc::new(Cell::new(0));
    let srv_run = Rc::clone(&srv);
    let srv_seen = Rc::clone(&seen);
    let srv_task = spawn_local(async move {
      let _ = srv_run.serve(CountingHandler { seen: srv_seen }).await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("bind client endpoint");
    let conn = timeout(Duration::from_secs(5), cli_ep.connect(addr))
      .await
      .expect("client connect timeout")
      .expect("client connect");
    let client = RpcClient::new(conn);

    // Saturate all 8 read_sem slots with silent partial-header streams.
    let mut stalled = Vec::with_capacity(8);
    for _ in 0..8 {
      let mut s = client.open_stream().expect("open silent stream");
      s.send(&[FRAME_VER]).await.expect("send silent frame ver");
      stalled.push(s);
    }
    // Give the server accept loop a chance to accept all 8 silent streams.
    sleep(Duration::from_millis(20)).await;

    // A 9th stream sending a valid RPC must wait until head_timeout reclaims
    // one of the 8 read_sem slots before its stream task is spawned.
    let started = Instant::now();
    let mut valid = client.open_stream().expect("open valid stream");
    write_frame(
      &mut valid,
      &RpcFrame::new(MsgKind::UnaryReq, 1, 1, b"bounded".to_vec()),
      true,
    )
    .await
    .expect("write valid frame");
    assert!(
      timeout(Duration::from_millis(40), read_frame(&mut valid))
        .await
        .is_err(),
      "9th stream must wait behind full read_sem before dispatch task spawns"
    );

    let resp = timeout(Duration::from_millis(500), read_frame(&mut valid))
      .await
      .expect("read valid resp timeout")
      .expect("read valid resp")
      .expect("valid resp frame");
    assert_eq!(resp.kind, MsgKind::RespOk);
    assert_eq!(resp.payload, b"bounded");
    assert_eq!(seen.get(), 1);
    assert!(started.elapsed() >= Duration::from_millis(80));

    // Verify shutdown returns promptly without waiting full head_timeout on silent streams.
    drop(stalled);
    let mut silent = client.open_stream().expect("open shutdown silent stream");
    silent
      .send(&[FRAME_VER])
      .await
      .expect("send shutdown silent frame ver");
    sleep(Duration::from_millis(10)).await;
    timeout(Duration::from_millis(100), srv.shutdown())
      .await
      .expect("shutdown must cancel read_sem wait promptly");
    let _ = srv_task.await;
  });
}

#[test]
fn hg1_26_send_err_times_out_against_flow_blocked_peer() {
  run(async {
    // Peer advertises a tiny 64-byte stream window and never reads from it.
    let srv_ep = Rc::new(
      PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
      )
      .expect("bind server endpoint"),
    );
    let addr = srv_ep.local_addr().expect("server local addr");

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_stream_window(64),
    )
    .expect("bind client endpoint");

    let srv_accept_ep = Rc::clone(&srv_ep);
    let srv_accept = spawn_local(async move {
      timeout(Duration::from_secs(5), srv_accept_ep.accept())
        .await
        .expect("server accept timeout")
        .expect("server accept")
    });
    let cli_conn = timeout(Duration::from_secs(5), cli_ep.connect(addr))
      .await
      .expect("client connect timeout")
      .expect("client connect");
    let srv_conn = srv_accept.await.expect("server accept task");

    let mut cli_stream = cli_conn.open_bidi().expect("open client bidi");
    cli_stream.send(b"ping").await.expect("send ping");
    let mut srv_stream = timeout(Duration::from_secs(5), srv_conn.accept_bidi())
      .await
      .expect("server accept_bidi timeout")
      .expect("server accept_bidi");
    let mut req_buf = [0_u8; 4];
    srv_stream
      .recv_exact_into(&mut req_buf)
      .await
      .expect("recv ping");

    // Fill the server stream's 1 MiB send buffer against the client's 1024-byte
    // stream window while `cli_stream` intentionally stops reading, then verify
    // `send_err` hits its internal 2s write timeout instead of hanging.
    let fill = vec![b'a'; 1 << 20];
    srv_stream
      .send(&fill)
      .await
      .expect("fill server stream buffer");
    let started = Instant::now();
    let res = timeout(
      Duration::from_secs(4),
      send_err(&mut srv_stream, 7, 9, 503, "flow blocked"),
    )
    .await
    .expect("send_err must enforce its internal write timeout");
    assert!(
      matches!(res, Err(RpcErr::Timeout)),
      "expected RpcErr::Timeout on stalled reader, got {res:?}"
    );
    assert!(started.elapsed() >= Duration::from_millis(1500));

    drop(cli_stream);
    cli_conn.close().await;
    srv_conn.close().await;
    drop((cli_ep, srv_ep));
  });
}

#[test]
fn hg1_26_send_err_delivers_err_frame_without_copy() {
  run(async {
    let srv_ep = Rc::new(
      PlainEndpoint::bind(
        current_net_core(),
        loopback(),
        PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
      )
      .expect("bind server endpoint"),
    );
    let addr = srv_ep.local_addr().expect("server local addr");

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind client endpoint");

    let srv_accept_ep = Rc::clone(&srv_ep);
    let srv_accept = spawn_local(async move {
      timeout(Duration::from_secs(5), srv_accept_ep.accept())
        .await
        .expect("server accept timeout")
        .expect("accept conn")
    });
    let cli_conn = timeout(Duration::from_secs(5), cli_ep.connect(addr))
      .await
      .expect("client connect timeout")
      .expect("connect");
    let srv_conn = srv_accept.await.expect("server conn");

    let mut cli_s1 = cli_conn.open_bidi().expect("open cli_s1");
    cli_s1.send(b"a").await.expect("send a");
    let mut srv_s1 = timeout(Duration::from_secs(5), srv_conn.accept_bidi())
      .await
      .expect("accept srv_s1 timeout")
      .expect("accept srv_s1");
    let mut b = [0_u8; 1];
    srv_s1.recv_exact_into(&mut b).await.expect("recv a");

    send_err(&mut srv_s1, 11, 22, 503, "server overloaded")
      .await
      .expect("send_err non-empty");
    let resp1 = timeout(Duration::from_secs(5), read_frame(&mut cli_s1))
      .await
      .expect("read resp1 timeout")
      .expect("read resp1")
      .expect("some resp1");
    assert_eq!(resp1.kind, MsgKind::RespErr);
    assert_eq!(resp1.service_id, 11);
    assert_eq!(resp1.method_id, 22);
    assert_eq!(resp1.err_code, 503);
    assert_eq!(resp1.payload, b"server overloaded");

    let mut cli_s2 = cli_conn.open_bidi().expect("open cli_s2");
    cli_s2.send(b"b").await.expect("send b");
    let mut srv_s2 = timeout(Duration::from_secs(5), srv_conn.accept_bidi())
      .await
      .expect("accept srv_s2 timeout")
      .expect("accept srv_s2");
    srv_s2.recv_exact_into(&mut b).await.expect("recv b");

    send_err(&mut srv_s2, 11, 23, 499, "")
      .await
      .expect("send_err empty");
    let resp2 = timeout(Duration::from_secs(5), read_frame(&mut cli_s2))
      .await
      .expect("read resp2 timeout")
      .expect("read resp2")
      .expect("some resp2");
    assert_eq!(resp2.kind, MsgKind::RespErr);
    assert_eq!(resp2.service_id, 11);
    assert_eq!(resp2.method_id, 23);
    assert_eq!(resp2.err_code, 499);
    assert!(resp2.payload.is_empty());

    cli_conn.close().await;
    srv_conn.close().await;
    drop((cli_ep, srv_ep));
  });
}

#[derive(Clone)]
struct SlowBoundedHandler {
  hold: Duration,
  active: Rc<Cell<usize>>,
  peak: Rc<Cell<usize>>,
}

impl<D: UdpDriver + 'static> RpcHandler<D> for SlowBoundedHandler {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    let cur = self.active.get() + 1;
    self.active.set(cur);
    if cur > self.peak.get() {
      self.peak.set(cur);
    }
    sleep(self.hold).await;
    self.active.set(self.active.get().saturating_sub(1));
    write_frame(
      &mut stream,
      &RpcFrame::new(
        MsgKind::RespOk,
        first.service_id,
        first.method_id,
        first.payload,
      ),
      true,
    )
    .await
  }
}

#[test]
fn hg1_26_high_concurrency_flood_respects_read_sem_and_limits() {
  run(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("bind server");
    let addr = ep.local_addr().expect("server addr");
    let srv = Rc::new(RpcServer::with_limits(
      ep,
      ServerLimits::default()
        .with_max_inflight_streams(2)
        .with_max_queued_streams(2)
        .with_head_timeout(Duration::from_millis(120)),
    ));
    let active = Rc::new(Cell::new(0_usize));
    let peak = Rc::new(Cell::new(0_usize));
    let srv_run = Rc::clone(&srv);
    let handler = SlowBoundedHandler {
      hold: Duration::from_millis(60),
      active: Rc::clone(&active),
      peak: Rc::clone(&peak),
    };
    let srv_task = spawn_local(async move {
      let _ = srv_run.serve(handler).await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("bind client");
    let conn = cli_ep.connect(addr).await.expect("connect");
    let client = RpcClient::new(conn.clone());

    let mut tasks = Vec::with_capacity(24);
    for seq in 0..24_u32 {
      let cli = client.clone();
      tasks.push(spawn_local(async move {
        let mut s = cli.open_stream().expect("open bidi");
        write_frame(
          &mut s,
          &RpcFrame::new(MsgKind::UnaryReq, 3, 1, seq.to_le_bytes().to_vec()),
          true,
        )
        .await
        .expect("write req");
        read_frame(&mut s).await.expect("read resp").expect("frame")
      }));
    }

    sleep(Duration::from_millis(15)).await;
    let mid = srv.metrics();
    assert!(mid.inflight_streams <= 2, "mid={mid:?}");
    assert!(mid.queued_streams <= 2, "mid={mid:?}");

    let mut ok_cnt = 0_usize;
    let mut overloaded_cnt = 0_usize;
    for t in tasks {
      let frame = t.await.expect("task join");
      match frame.kind {
        MsgKind::RespOk => ok_cnt += 1,
        MsgKind::RespErr if frame.err_code == hio_rpc::ERR_OVERLOADED => overloaded_cnt += 1,
        other => panic!("unexpected frame kind {other:?} err={}", frame.err_code),
      }
    }

    assert!(peak.get() <= 2, "peak={}", peak.get());
    assert!(ok_cnt >= 4, "ok_cnt={ok_cnt}");
    assert!(overloaded_cnt >= 1, "overloaded_cnt={overloaded_cnt}");
    assert_eq!(ok_cnt + overloaded_cnt, 24);

    sleep(Duration::from_millis(20)).await;
    let end = srv.metrics();
    assert_eq!(end.inflight_streams, 0, "end={end:?}");
    assert_eq!(end.queued_streams, 0, "end={end:?}");
    assert_eq!(end.inflight_bytes, 0, "end={end:?}");

    timeout(Duration::from_millis(200), srv.shutdown())
      .await
      .expect("shutdown completes");
    let _ = srv_task.await;
  });
}

#[test]
fn hg1_26_set_server_read_sem_gates_spawn() {
  run(async {
    let set = PlainEndpointSet::bind_all(
      current_net_core(),
      &[loopback()],
      PlainCfg::new(DcidRoute::new(0, 0))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("endpoint set");
    let addr = set.local_addr_li().expect("local addrs")[0];
    let srv = Rc::new(RpcSetServer::with_limits(
      set,
      ServerLimits::default()
        .with_max_inflight_streams(2)
        .with_max_queued_streams(2)
        .with_head_timeout(Duration::from_millis(140)),
    ));
    let seen = Rc::new(Cell::new(0_usize));
    let srv_run = Rc::clone(&srv);
    let srv_seen = Rc::clone(&seen);
    let _srv_task = spawn_local(async move {
      let _ = srv_run.serve(CountingHandler { seen: srv_seen }).await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_max_streams_bidi(64),
    )
    .expect("bind client");
    let conn = cli_ep.connect(addr).await.expect("connect");
    let client = RpcClient::new(conn.clone());

    let mut stalled = Vec::with_capacity(8);
    for _ in 0..8 {
      let mut s = client.open_stream().expect("open silent");
      s.send(&[FRAME_VER]).await.expect("send version byte");
      stalled.push(s);
    }
    sleep(Duration::from_millis(20)).await;

    let started = Instant::now();
    let mut valid = client.open_stream().expect("open valid");
    write_frame(
      &mut valid,
      &RpcFrame::new(MsgKind::UnaryReq, 1, 1, b"set-bounded".to_vec()),
      true,
    )
    .await
    .expect("write valid");
    assert!(
      timeout(Duration::from_millis(40), read_frame(&mut valid))
        .await
        .is_err(),
      "9th stream on RpcSetServer must wait behind full read_sem"
    );

    let resp = timeout(Duration::from_millis(500), read_frame(&mut valid))
      .await
      .expect("resp timeout")
      .expect("read frame")
      .expect("resp frame");
    assert_eq!(resp.kind, MsgKind::RespOk);
    assert_eq!(resp.payload, b"set-bounded");
    assert_eq!(seen.get(), 1);
    assert!(started.elapsed() >= Duration::from_millis(80));

    drop(stalled);
    conn.close().await;
  });
}
