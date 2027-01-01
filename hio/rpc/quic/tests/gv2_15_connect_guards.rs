//! GV2_15 regression tests: handshake confirmation timeout under zero idle
//! timeout, cancelled `connect` connection/CID reclamation after `drain_ms`,
//! and `with_handshake_timeout(Duration::MAX)` without `Instant` overflow.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  mem,
  net::SocketAddr,
  rc::Rc,
  time::Duration,
};

use hio_buf::LocalBufMut;
use hio_exec::{Either, Executor, join, select, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::{LinuxDriver as PlatDriver, LinuxWake as PlatWake};
#[cfg(target_os = "macos")]
use hio_mac::{MacDriver as PlatDriver, MacWake as PlatWake};
use hio_net::NetCore;
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, Error, ServerCfg};
use hio_signal::ShutdownFlag;
use hio_sync::AbortSource;
use hio_trait::{DriverCfg, IoResult};
use hio_udp::UdpSock;
#[cfg(target_os = "windows")]
use hio_win::{WinDriver as PlatDriver, WinWake as PlatWake};
use rustls::{
  RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

const ALPN: &[u8] = b"h3";
const SERVER_NAME: &str = "localhost";
const RELAY_BUF_CAP: usize = 2048;

struct Runtime {
  driver: Rc<PlatDriver>,
  _wake: PlatWake,
}

impl Runtime {
  fn new() -> IoResult<Self> {
    let (driver, wake) = PlatDriver::new(&DriverCfg::new())?;
    Ok(Self {
      driver,
      _wake: wake,
    })
  }

  fn net_core(&self) -> NetCore<PlatDriver> {
    NetCore::new(Rc::clone(&self.driver))
  }

  fn block_on<F: Future>(&self, fut: F) -> F::Output {
    Executor::new(Rc::clone(&self.driver)).block_on(Box::pin(fut))
  }
}

fn any_addr() -> SocketAddr {
  "127.0.0.1:0".parse().expect("loopback addr")
}

fn build_cfgs(server_cfg: EndpointCfg, client_cfg: EndpointCfg) -> (ClientCfg, ServerCfg) {
  let cert = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut roots = RootCertStore::empty();
  roots.add(cert.clone()).expect("trust anchor");
  let client = ClientCfg::tls(client_cfg, roots, &[ALPN]).expect("client cfg");
  let server = ServerCfg::tls(server_cfg, vec![cert], key, &[ALPN]).expect("server cfg");
  (client, server)
}

async fn relay_drop_1rtt_to_client(
  front: Rc<UdpSock<PlatDriver>>,
  back: Rc<UdpSock<PlatDriver>>,
  server_addr: SocketAddr,
  client_addr: SocketAddr,
  stop: ShutdownFlag,
  dropped_1rtt: Rc<Cell<u32>>,
) {
  let mut rx_c2s = LocalBufMut::with_cap(RELAY_BUF_CAP);
  let mut rx_s2c = LocalBufMut::with_cap(RELAY_BUF_CAP);
  let c2s = async {
    loop {
      let (res, buf) = match select(front.recv_from(mem::take(&mut rx_c2s)), stop.wait()).await {
        Either::Left(pair) => pair,
        Either::Right(()) => return,
      };
      rx_c2s = buf;
      let Ok((n, _)) = res else {
        continue;
      };
      let _ = back.send_to(rx_c2s[..n].to_vec(), server_addr).await;
    }
  };
  let s2c = async {
    loop {
      let (res, buf) = match select(back.recv_from(mem::take(&mut rx_s2c)), stop.wait()).await {
        Either::Left(pair) => pair,
        Either::Right(()) => return,
      };
      rx_s2c = buf;
      let Ok((n, _)) = res else {
        continue;
      };
      if n > 0 && (rx_s2c[0] & 0x80) == 0 {
        dropped_1rtt.set(dropped_1rtt.get().saturating_add(1));
        continue;
      }
      let _ = front.send_to(rx_s2c[..n].to_vec(), client_addr).await;
    }
  };
  let _ = join(c2s, s2c).await;
}

#[test]
fn handshake_done_drop_with_zero_idle_fails_within_handshake_timeout() {
  let rt = Runtime::new().expect("runtime");
  let net = rt.net_core();
  rt.block_on(async move {
    let server_ep = EndpointCfg::default()
      .with_drain_ms(50)
      .with_idle_ms(0)
      .with_handshake_timeout(Duration::from_millis(500));
    let client_ep = EndpointCfg::default()
      .with_drain_ms(50)
      .with_idle_ms(0)
      .with_handshake_timeout(Duration::from_millis(120));
    let (client_cfg, server_cfg) = build_cfgs(server_ep, client_ep);

    let server =
      Rc::new(Endpoint::bind_server(net.clone(), any_addr(), server_cfg).expect("server"));
    let client =
      Rc::new(Endpoint::bind_client(net.clone(), any_addr(), client_cfg).expect("client"));
    let front = Rc::new(UdpSock::bind(net.clone(), any_addr()).expect("front"));
    let back = Rc::new(UdpSock::bind(net, any_addr()).expect("back"));

    let server_addr = server.local_addr().expect("server addr");
    let client_addr = client.local_addr().expect("client addr");
    let front_addr = front.local_addr().expect("front addr");

    let stop = ShutdownFlag::new();
    let dropped_1rtt = Rc::new(Cell::new(0_u32));
    let server_task = spawn_local({
      let ep = Rc::clone(&server);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let client_task = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let relay_task = spawn_local(relay_drop_1rtt_to_client(
      front,
      back,
      server_addr,
      client_addr,
      stop.clone(),
      Rc::clone(&dropped_1rtt),
    ));

    let res = timeout(
      Duration::from_secs(2),
      client.connect(front_addr, SERVER_NAME),
    )
    .await
    .expect("connect must fail by handshake_timeout instead of hanging");
    let Err(err) = res else {
      panic!("expected Error::Closed on HANDSHAKE_DONE timeout");
    };
    assert!(
      matches!(err, Error::Closed),
      "expected Error::Closed on HANDSHAKE_DONE timeout, got {err:?}"
    );
    assert!(
      dropped_1rtt.get() >= 1,
      "expected at least one 1-RTT packet carrying HANDSHAKE_DONE to be dropped"
    );

    stop.set();
    let _ = timeout(Duration::from_secs(2), join(server_task, client_task))
      .await
      .expect("endpoints drain");
    let _ = timeout(Duration::from_secs(2), relay_task)
      .await
      .expect("relay stop");
  });
}

#[test]
fn cancelled_connect_reclaims_conn_and_cid_after_drain() {
  let rt = Runtime::new().expect("runtime");
  let net = rt.net_core();
  rt.block_on(async move {
    let client_ep = EndpointCfg::default().with_drain_ms(60);
    let (client_cfg, _) = build_cfgs(EndpointCfg::default(), client_ep);
    let client =
      Rc::new(Endpoint::bind_client(net.clone(), any_addr(), client_cfg).expect("client"));
    let blackhole = UdpSock::bind(net, any_addr()).expect("blackhole");
    let blackhole_addr = blackhole.local_addr().expect("blackhole addr");

    let stop = ShutdownFlag::new();
    let client_task = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });

    let timed_out = timeout(
      Duration::from_millis(25),
      client.connect(blackhole_addr, SERVER_NAME),
    )
    .await;
    assert!(timed_out.is_err(), "blackhole connect should be cancelled");

    sleep(Duration::from_millis(160)).await;
    #[cfg(feature = "test-support")]
    {
      assert_eq!(client.conn_len(), 0, "cancelled connect leaked inner.conn");
      assert_eq!(client.cid_len(), 0, "cancelled connect leaked inner.cid");
    }

    stop.set();
    let loop_res = timeout(Duration::from_secs(2), client_task)
      .await
      .expect("client loop must exit cleanly after connect cancel");
    let () = loop_res
      .expect("client loop ok")
      .expect("endpoint run exits cleanly");
    drop(blackhole);
  });
}

#[test]
fn with_handshake_timeout_duration_max_connects_without_panic() {
  let rt = Runtime::new().expect("runtime");
  let net = rt.net_core();
  rt.block_on(async move {
    let ep_cfg = EndpointCfg::default()
      .with_drain_ms(50)
      .with_handshake_timeout(Duration::MAX);
    assert_eq!(ep_cfg.handshake_ms, u64::MAX);
    let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg);

    let server =
      Rc::new(Endpoint::bind_server(net.clone(), any_addr(), server_cfg).expect("server"));
    let client = Rc::new(Endpoint::bind_client(net, any_addr(), client_cfg).expect("client"));
    let server_addr = server.local_addr().expect("server addr");

    let stop = ShutdownFlag::new();
    let server_task = spawn_local({
      let ep = Rc::clone(&server);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let client_task = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });

    let accepted = Rc::new(RefCell::new(None));
    let accept_task = spawn_local({
      let ep = Rc::clone(&server);
      let slot = Rc::clone(&accepted);
      async move {
        let conn = ep.accept().await.expect("accept");
        *slot.borrow_mut() = Some(conn);
      }
    });

    let client_conn = timeout(
      Duration::from_secs(5),
      client.connect(server_addr, SERVER_NAME),
    )
    .await
    .expect("connect timeout")
    .expect("connect ok");
    timeout(Duration::from_secs(2), accept_task)
      .await
      .expect("accept task")
      .expect("accept ok");
    assert!(client_conn.is_established());
    assert!(
      accepted
        .borrow()
        .as_ref()
        .is_some_and(|c| c.is_established())
    );

    stop.set();
    let (sr, cr) = timeout(Duration::from_secs(5), join(server_task, client_task))
      .await
      .expect("drain timeout");
    sr.expect("server ok").expect("server loop ok");
    cr.expect("client ok").expect("client loop ok");
  });
}

#[test]
fn run_with_abort_connects_and_drains_cleanly() {
  let rt = Runtime::new().expect("runtime");
  let net = rt.net_core();
  rt.block_on(async move {
    let ep_cfg = EndpointCfg::default().with_drain_ms(50);
    let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg);

    let server =
      Rc::new(Endpoint::bind_server(net.clone(), any_addr(), server_cfg).expect("server"));
    let client = Rc::new(Endpoint::bind_client(net, any_addr(), client_cfg).expect("client"));
    let server_addr = server.local_addr().expect("server addr");

    let abort = AbortSource::new();
    let server_task = spawn_local({
      let ep = Rc::clone(&server);
      let tok = abort.token();
      async move { ep.run_with_abort(&tok).await }
    });
    let client_task = spawn_local({
      let ep = Rc::clone(&client);
      let tok = abort.token();
      async move { ep.run_with_abort(&tok).await }
    });

    let accept_task = spawn_local({
      let ep = Rc::clone(&server);
      async move { ep.accept().await.expect("accept") }
    });

    let client_conn = timeout(
      Duration::from_secs(5),
      client.connect(server_addr, SERVER_NAME),
    )
    .await
    .expect("connect timeout")
    .expect("connect ok");
    let server_conn = timeout(Duration::from_secs(2), accept_task)
      .await
      .expect("accept task")
      .expect("accept ok");
    assert!(client_conn.is_established());
    assert!(server_conn.is_established());

    abort.abort();
    let (sr, cr) = timeout(Duration::from_secs(5), join(server_task, client_task))
      .await
      .expect("drain timeout");
    sr.expect("server ok").expect("server loop ok");
    cr.expect("client ok").expect("client loop ok");
  });
}
