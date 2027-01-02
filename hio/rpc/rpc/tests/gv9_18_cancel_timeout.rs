//! Regression tests for `GV9_18`:
//! 1. Server `Cancel` frame must keep `read_permit` across reading its 8-byte payload so
//!    stalled `Cancel` streams cannot bypass `read_sem`.
//! 2. `timeout_ms` overflow must be rejected with `ERR_DEADLINE_EXCEEDED` instead of
//!    silently degrading to `DeadlineNs::EMPTY`.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::pin,
  rc::Rc,
  time::Duration,
};

use hio_exec::{Either, Executor, select, sleep, spawn_local};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, ERR_DEADLINE_EXCEEDED, FRAME_VER, MsgKind, RpcClient, RpcFrame, RpcHandler, RpcResult,
  RpcServer, ServerLimits, read_frame, write_frame,
};
use hio_trait::{DriverCfg, UdpDriver};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

thread_local! {
  static CURRENT_NET: RefCell<Option<NetCore<PlatDriver>>> = const { RefCell::new(None) };
}

fn run<F: Future>(fut: F) -> F::Output {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("native driver");
  let core = NetCore::new(Rc::clone(&driver));
  CURRENT_NET.with(|slot| {
    *slot.borrow_mut() = Some(core);
  });
  Executor::new(driver).block_on(fut)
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

const SVC: u32 = 918;
const M_ECHO: u32 = 1;
const M_DEADLINE_NS: u32 = 2;

#[derive(Clone)]
struct CountingHandler {
  invoked: Rc<Cell<u64>>,
  last_deadline_ns: Rc<Cell<Option<u64>>>,
}

impl<D: UdpDriver + 'static> RpcHandler<D> for CountingHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<D>,
  ) -> RpcResult<()> {
    self.invoked.set(self.invoked.get() + 1);
    self.last_deadline_ns.set(ctx.deadline_ns());
    let body = if first.method_id == M_DEADLINE_NS {
      ctx.deadline_ns().unwrap_or(0).to_le_bytes().to_vec()
    } else {
      first.payload
    };
    write_frame(
      &mut stream,
      &RpcFrame::new(MsgKind::RespOk, SVC, first.method_id, body),
      true,
    )
    .await
  }
}

fn encode_cancel_head_without_payload() -> [u8; 17] {
  let mut buf = [0_u8; 17];
  buf[0] = FRAME_VER;
  buf[1] = 6; // MsgKind::Cancel
  buf[2] = 0; // flags
  buf[3..5].copy_from_slice(&0_u16.to_le_bytes());
  buf[5..9].copy_from_slice(&0_u32.to_le_bytes());
  buf[9..13].copy_from_slice(&0_u32.to_le_bytes());
  buf[13..17].copy_from_slice(&8_u32.to_le_bytes());
  buf
}

#[test]
fn gv9_18_stalled_cancel_payload_holds_read_permit() {
  run(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind server");
    let addr = ep.local_addr().expect("addr");
    let invoked = Rc::new(Cell::new(0_u64));
    let last_deadline_ns = Rc::new(Cell::new(None));
    // `read_cap` is `((1 + 0) * 2).clamp(8, MAX_PERMIT) == 8`.
    let srv = Rc::new(RpcServer::with_limits(
      ep,
      ServerLimits::default()
        .with_max_inflight_streams(1)
        .with_max_queued_streams(0)
        .with_head_timeout(Duration::from_secs(2)),
    ));
    let srv_run = Rc::clone(&srv);
    let handler_invoked = Rc::clone(&invoked);
    let handler_dl = Rc::clone(&last_deadline_ns);
    let _srv_task = spawn_local(async move {
      let _ = srv_run
        .serve(CountingHandler {
          invoked: handler_invoked,
          last_deadline_ns: handler_dl,
        })
        .await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_accept_enabled(false),
    )
    .expect("bind client");
    let conn = cli_ep.connect(addr).await.expect("connect");
    let client = RpcClient::new(conn.clone());

    // Occupy all 8 `read_sem` permits with Cancel headers missing their 8-byte payload.
    let cancel_head = encode_cancel_head_without_payload();
    let mut stalled = Vec::with_capacity(8);
    for _ in 0..8 {
      let mut s = client.open_stream().expect("open stalled cancel");
      s.send_pair(&cancel_head, &[], false)
        .await
        .expect("send cancel head");
      stalled.push(s);
    }
    sleep(Duration::from_millis(25)).await;

    // A 9th stream must be blocked on `read_sem` while all 8 Cancel streams stall.
    let mut blocked_stream = client.open_stream().expect("open 9th stream");
    write_frame(
      &mut blocked_stream,
      &RpcFrame::new(MsgKind::UnaryReq, SVC, M_ECHO, b"hi".to_vec()),
      true,
    )
    .await
    .expect("send 9th req");

    let blocked_task = spawn_local(async move { read_frame(&mut blocked_stream).await });
    let mut blocked_task = pin!(blocked_task);
    let early = select(blocked_task.as_mut(), sleep(Duration::from_millis(60))).await;
    assert!(
      matches!(early, Either::Right(())),
      "9th stream bypassed read_sem while Cancel frames stalled on 8-byte payload"
    );
    assert_eq!(invoked.get(), 0);

    // Completing one stalled Cancel stream releases its `read_permit` and unblocks the 9th stream.
    let mut releaser = stalled.pop().expect("stalled stream");
    releaser
      .send_pair(&999_u64.to_le_bytes(), &[], true)
      .await
      .expect("finish cancel payload");

    let resp = blocked_task
      .await
      .expect("join blocked task")
      .expect("read 9th resp")
      .expect("9th frame");
    assert_eq!(resp.kind, MsgKind::RespOk);
    assert_eq!(resp.payload, b"hi");
    assert_eq!(invoked.get(), 1);

    drop(stalled);
    drop(client);
    conn.close().await;
  });
}

#[test]
fn gv9_18_timeout_ms_overflow_saturates_instead_of_degrading_to_empty_deadline() {
  run(async {
    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind server");
    let addr = ep.local_addr().expect("addr");
    let invoked = Rc::new(Cell::new(0_u64));
    let last_deadline_ns = Rc::new(Cell::new(None));
    let srv = Rc::new(RpcServer::with_limits(ep, ServerLimits::default()));
    let srv_run = Rc::clone(&srv);
    let handler_invoked = Rc::clone(&invoked);
    let handler_dl = Rc::clone(&last_deadline_ns);
    let _srv_task = spawn_local(async move {
      let _ = srv_run
        .serve(CountingHandler {
          invoked: handler_invoked,
          last_deadline_ns: handler_dl,
        })
        .await;
    });

    let cli_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, 1))
        .with_mode(PlainMode::Crc32c)
        .with_accept_enabled(false),
    )
    .expect("bind client");
    let conn = cli_ep.connect(addr).await.expect("connect");
    let client = RpcClient::new(conn.clone());

    // Advance clock slightly so `arrival > 0` exercises `saturating_add` overflow too.
    sleep(Duration::from_millis(2)).await;
    let add_overflow_ms = u64::MAX / 1_000_000;

    for huge_ms in [u64::MAX, (u64::MAX / 1_000_000) + 1, add_overflow_ms] {
      let mut stream = client.open_stream().expect("open stream");
      write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::UnaryReq, SVC, M_DEADLINE_NS, Vec::new())
          .with_timeout_ms(Some(huge_ms)),
        true,
      )
      .await
      .expect("write saturated-timeout request");
      let resp = read_frame(&mut stream)
        .await
        .expect("read response")
        .expect("response frame");
      assert_eq!(resp.kind, MsgKind::RespOk);
      assert_eq!(
        last_deadline_ns.get(),
        Some(u64::MAX),
        "timeout_ms={huge_ms} must saturate to Some(u64::MAX), never DeadlineNs::EMPTY"
      );
    }

    // Zero timeout still rejects immediately with ERR_DEADLINE_EXCEEDED.
    let mut zero_stream = client.open_stream().expect("open zero stream");
    write_frame(
      &mut zero_stream,
      &RpcFrame::new(MsgKind::UnaryReq, SVC, M_ECHO, Vec::new()).with_timeout_ms(Some(0)),
      true,
    )
    .await
    .expect("write zero-timeout request");
    let zero_resp = read_frame(&mut zero_stream)
      .await
      .expect("read zero response")
      .expect("zero response frame");
    assert_eq!(zero_resp.kind, MsgKind::RespErr);
    assert_eq!(zero_resp.err_code, ERR_DEADLINE_EXCEEDED);
    assert_eq!(invoked.get(), 3);
    assert_eq!(srv.metrics().rejected_expired, 1);

    drop(client);
    conn.close().await;
  });
}
