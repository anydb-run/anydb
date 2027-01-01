//! Regression tests for HG1_06: per-listener and global `max_conn` admission
//! across HTTP/1.x, dual-stack TCP, and HTTP/3 with zero descriptor leaks.

use core::{cell::Cell, str::from_utf8, time::Duration};
use std::rc::Rc;
#[cfg(target_os = "linux")]
use std::{fs::read_dir, sync::Mutex};

use hio_buf::WriteRentExt;
use hio_exec::{Executor, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_mock::MockDriver;
use hio_net::NetCore;
use hio_signal::ShutdownFlag;
use hio_srv::{Response, Router, Server, SrvCfg};
use hio_tcp::{TcpListener, TcpStream};
use hio_test_http::{connect, listen};
use hio_trait::{AsyncReadRent, DriverCfg, SignalKind};
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

#[cfg(target_os = "linux")]
#[expect(
  clippy::disallowed_types,
  reason = "serialize /proc/self/fd leak check across test threads"
)]
static FD_LOCK: Mutex<()> = Mutex::new(());

#[cfg(target_os = "linux")]
fn open_fd_cnt() -> usize {
  read_dir("/proc/self/fd")
    .expect("read /proc/self/fd")
    .count()
}

#[test]
fn per_listener_max_conn_blocks_idle_and_half_head_then_recovers_with_zero_fd_leak() {
  #[cfg(target_os = "linux")]
  let _fd_guard = FD_LOCK.lock().expect("fd lock");
  #[cfg(target_os = "linux")]
  let baseline_fds = open_fd_cnt();

  {
    let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("driver");
    let exec = Executor::new(Rc::clone(&driver));
    let drv = Rc::clone(&driver);
    exec.block_on(Box::pin(async move {
      let core = NetCore::new(drv);
      let listener = TcpListener::bind(core.clone(), "127.0.0.1:0").expect("bind");
      let addr = listener.local_addr().expect("addr");

      let cfg = SrvCfg::new();
      assert!(cfg.max_conn > 0 && cfg.global_max_conn >= cfg.max_conn);
      let clamped = SrvCfg::new().with_max_conn(0).with_global_max_conn(0);
      assert_eq!(clamped.max_conn, 1);
      assert_eq!(clamped.global_max_conn, 1);

      let flag = ShutdownFlag::new();
      let accepted = Rc::new(Cell::new(0_usize));
      let accepted_ref = Rc::clone(&accepted);
      let app = Router::new().get("/ok", || async { Response::ok("ok") });
      let srv = Server::with_listener(listener)
        .cfg(
          SrvCfg::new()
            .with_max_conn(2)
            .with_head_timeout(Duration::from_secs(10))
            .with_read_timeout(Some(Duration::from_secs(10)))
            .with_drain_timeout(Duration::from_millis(50)),
        )
        .with_shutdown_flag(flag.clone());

      let srv_task = spawn_local(async move {
        srv
          .serve_with_accept(app, async move |ln, draining| {
            if draining {
              return Ok(None);
            }
            let conn = ln.accept().await?;
            accepted_ref.set(accepted_ref.get() + 1);
            Ok(Some(conn))
          })
          .await
      });

      // Occupy both connection slots: one completely idle, one with a half-head.
      let idle = TcpStream::connect(core.clone(), addr)
        .await
        .expect("idle connect");
      let mut half = TcpStream::connect(core.clone(), addr)
        .await
        .expect("half connect");
      let (res, _) = half
        .write_all(b"GET /ok HTTP/1.1\r\nHost: x\r\n".as_slice())
        .await;
      res.expect("write half head");

      for _ in 0..40 {
        if accepted.get() >= 2 {
          break;
        }
        sleep(Duration::from_millis(2)).await;
      }
      assert_eq!(accepted.get(), 2);

      // Open 6 more connections concurrently while both slots stay occupied;
      // server must pause accept at max_conn == 2.
      let served = Rc::new(Cell::new(0_usize));
      let mut waiters = Vec::with_capacity(6);
      for _ in 0..6 {
        let c = core.clone();
        let served_c = Rc::clone(&served);
        waiters.push(spawn_local(async move {
          let mut s = TcpStream::connect(c, addr).await.expect("queued connect");
          let (res, _) = s
            .write_all(b"GET /ok HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n".as_slice())
            .await;
          res.expect("write req");
          let buf = vec![0_u8; 256];
          let (res, buf) = s.read(buf).await;
          let n = res.expect("read resp");
          let text = from_utf8(&buf[..n]).expect("utf8");
          assert!(text.starts_with("HTTP/1.1 200 OK"), "got {text}");
          served_c.set(served_c.get() + 1);
        }));
      }

      sleep(Duration::from_millis(40)).await;
      assert_eq!(
        accepted.get(),
        2,
        "server accepted past max_conn while idle + half-head held slots"
      );
      assert_eq!(served.get(), 0);

      // Release both slots; all 6 queued clients must recover and finish cleanly.
      drop(idle);
      drop(half);
      for w in waiters {
        timeout(Duration::from_secs(3), w)
          .await
          .expect("waiter timeout")
          .expect("waiter join");
      }
      assert_eq!(served.get(), 6);
      assert_eq!(accepted.get(), 8);

      flag.set();
      srv_task
        .await
        .expect("srv join")
        .expect("srv clean shutdown");
      sleep(Duration::from_millis(10)).await;
    }));
  }

  #[cfg(target_os = "linux")]
  assert_eq!(
    open_fd_cnt(),
    baseline_fds,
    "server or clients leaked file descriptors"
  );
}

#[test]
fn global_max_conn_caps_multiple_listeners_and_recovers_on_release() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let (ln_a, addr_a) = listen(&driver);
    let (ln_b, addr_b) = listen(&driver);
    let flag_a = ShutdownFlag::new();
    let flag_b = ShutdownFlag::new();
    let app_a = Router::new().get("/a", || async { Response::ok("A") });
    let app_b = Router::new().get("/b", || async { Response::ok("B") });

    let cfg = SrvCfg::new()
      .with_max_conn(4)
      .with_global_max_conn(3)
      .with_drain_timeout(Duration::from_millis(50));
    let task_a = spawn_local(
      Server::with_listener(ln_a)
        .cfg(cfg)
        .with_shutdown_flag(flag_a)
        .serve(app_a),
    );
    let task_b = spawn_local(
      Server::with_listener(ln_b)
        .cfg(cfg)
        .with_shutdown_flag(flag_b)
        .serve(app_b),
    );

    // 2 idle on A + 1 half-head on B fills global_max_conn (3).
    let idle_a1 = connect(&driver, addr_a).await;
    let idle_a2 = connect(&driver, addr_a).await;
    let mut half_b1 = connect(&driver, addr_b).await;
    half_b1.send(b"GET /b HTTP/1.1\r\n").await;

    // 4th connection on B must wait while global cap == 3 is full.
    let mut extra_b = connect(&driver, addr_b).await;
    extra_b
      .send(b"GET /b HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
      .await;
    let stalled = timeout(Duration::from_millis(30), extra_b.recv_response()).await;
    assert!(
      stalled.is_err(),
      "4th global connection must block at global_max_conn == 3"
    );

    // Dropping one idle connection on A frees a global permit for B.
    drop(idle_a1);
    let resp = timeout(Duration::from_millis(200), extra_b.recv_response())
      .await
      .expect("listener B must resume once A frees global permit");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, b"B");

    drop(idle_a2);
    drop(half_b1);
    driver.inject_signal(SignalKind::Terminate);
    task_a.await.expect("task A").expect("serve A");
    task_b.await.expect("task B").expect("serve B");
  }));
}

#[test]
fn global_spare_permit_serves_other_listener_while_one_listener_is_full() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(Box::pin(async move {
    let (ln_a, addr_a) = listen(&driver);
    let (ln_b, addr_b) = listen(&driver);
    let flag_a = ShutdownFlag::new();
    let flag_b = ShutdownFlag::new();
    let app_a = Router::new().get("/a", || async { Response::ok("A") });
    let app_b = Router::new().get("/b", || async { Response::ok("B") });
    let cfg = SrvCfg::new()
      .with_max_conn(1)
      .with_global_max_conn(2)
      .with_drain_timeout(Duration::from_millis(50));
    let task_a = spawn_local(
      Server::with_listener(ln_a)
        .cfg(cfg)
        .with_shutdown_flag(flag_a)
        .serve(app_a),
    );
    let task_b = spawn_local(
      Server::with_listener(ln_b)
        .cfg(cfg)
        .with_shutdown_flag(flag_b)
        .serve(app_b),
    );

    // One keep-alive connection fills listener A and one global permit, while
    // the shared global semaphore keeps one spare permit.
    let mut conn_a = connect(&driver, addr_a).await;
    conn_a.send(b"GET /a HTTP/1.1\r\nHost: x\r\n\r\n").await;
    let resp_a = timeout(Duration::from_millis(200), conn_a.recv_response())
      .await
      .expect("listener A must answer");
    assert_eq!(resp_a.status, 200);
    assert_eq!(resp_a.body, b"A");

    // Listener B takes the spare global permit and its own listener permit
    // without ping-ponging against the full listener A.
    let mut conn_b = connect(&driver, addr_b).await;
    conn_b
      .send(b"GET /b HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
      .await;
    let resp_b = timeout(Duration::from_millis(200), conn_b.recv_response())
      .await
      .expect("listener B must get the spare global permit");
    assert_eq!(resp_b.status, 200);
    assert_eq!(resp_b.body, b"B");

    drop(conn_a);
    driver.inject_signal(SignalKind::Terminate);
    task_a.await.expect("task A").expect("serve A");
    task_b.await.expect("task B").expect("serve B");
  }));
}

#[cfg(feature = "h3")]
mod h3_max_conn {
  use std::{net::SocketAddr, rc::Rc, sync::Arc, time::Duration};

  use hio_buf::{LocalBuf, WriteRentExt};
  use hio_exec::{Executor, JoinHandle, sleep, spawn_local, timeout};
  use hio_h3::{H3ClientConn, H3ConnCfg, RequestHead, code as h3_code};
  #[cfg(target_os = "linux")]
  use hio_linux::LinuxDriver as PlatDriver;
  #[cfg(target_os = "macos")]
  use hio_mac::MacDriver as PlatDriver;
  use hio_net::NetCore;
  use hio_quic::{ClientCfg, Endpoint, EndpointCfg, QuicConn, ServerCfg, crypto::provider};
  use hio_quic_dcid::DcidRoute;
  use hio_signal::ShutdownFlag;
  use hio_srv::{H3Cfg, Response, Router, Server, SrvCfg};
  use hio_tcp::TcpStream;
  use hio_trait::{AsyncReadRent, DriverCfg, ErrorKind};
  use hio_udp::UdpSock;
  #[cfg(target_os = "windows")]
  use hio_win::WinDriver as PlatDriver;
  use rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
  };

  #[expect(
    clippy::disallowed_types,
    reason = "rustls QUIC configuration is shared through Arc"
  )]
  fn tls_pair() -> (Arc<ClientConfig>, Arc<ServerConfig>) {
    let cert_der = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
    let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
    let mut root = RootCertStore::empty();
    root.add(cert_der.clone()).expect("trust anchor");
    let mut client = ClientConfig::builder_with_provider(Arc::new(provider()))
      .with_safe_default_protocol_versions()
      .expect("versions")
      .with_root_certificates(root)
      .with_no_client_auth();
    client.alpn_protocols = vec![hio_h3::ALPN_H3.to_vec()];
    let mut server = ServerConfig::builder_with_provider(Arc::new(provider()))
      .with_safe_default_protocol_versions()
      .expect("versions")
      .with_no_client_auth()
      .with_single_cert(vec![cert_der], key)
      .expect("server tls");
    server.alpn_protocols = vec![hio_h3::ALPN_H3.to_vec()];
    (Arc::new(client), Arc::new(server))
  }

  fn head(path: &str) -> RequestHead {
    RequestHead {
      method: LocalBuf::from_static(b"GET"),
      scheme: Some(LocalBuf::from_static(b"https")),
      authority: Some(LocalBuf::from_static(b"localhost")),
      path: Some(LocalBuf::copy_from_slice(path.as_bytes())),
      field_li: Vec::new(),
      content_length: None,
    }
  }

  async fn dial_quic(core: NetCore<PlatDriver>, addr: SocketAddr) -> (QuicConn, ShutdownFlag) {
    let (client_tls, _) = tls_pair();
    let client = Rc::new(
      Endpoint::client(
        UdpSock::bind(core, "127.0.0.1:0").expect("client udp"),
        ClientCfg {
          cfg: EndpointCfg::default(),
          tls: client_tls,
        },
      )
      .expect("client endpoint"),
    );
    let flag = ShutdownFlag::new();
    spawn_local({
      let client = Rc::clone(&client);
      let flag = flag.clone();
      async move {
        let _ = client.run(&flag).await;
      }
    })
    .detach();
    let conn = timeout(Duration::from_secs(5), client.connect(addr, "localhost"))
      .await
      .expect("connect timeout")
      .expect("quic connect");
    (conn, flag)
  }

  async fn dial_h3(core: NetCore<PlatDriver>, addr: SocketAddr) -> (H3ClientConn, ShutdownFlag) {
    let (conn, flag) = dial_quic(core, addr).await;
    let h3 = H3ClientConn::connect(conn, H3ConnCfg::default())
      .await
      .expect("h3 connect");
    (h3, flag)
  }

  async fn wait_rejected(conn: &QuicConn) {
    for _ in 0..200 {
      if let Some((app, code, _)) = conn.close_reason() {
        assert!(app);
        assert_eq!(code, h3_code::H3_REQUEST_REJECTED);
        return;
      }
      sleep(Duration::from_millis(5)).await;
    }
    panic!("expected H3 connection rejection with H3_REQUEST_REJECTED");
  }

  fn bind_dual_stack(
    core: NetCore<PlatDriver>,
    cfg: SrvCfg,
    flag: ShutdownFlag,
  ) -> (Server<PlatDriver>, UdpSock<PlatDriver>, SocketAddr) {
    let mut held = Vec::new();
    for attempt in 0..64 {
      let server = Server::on(core.clone(), "127.0.0.1:0")
        .expect("bind")
        .cfg(cfg)
        .with_shutdown_flag(flag.clone());
      let addr = server.local_addr().expect("addr");
      match UdpSock::bind(core.clone(), addr) {
        Ok(sock) => return (server, sock, addr),
        Err(err) if err.kind() == ErrorKind::AddrInUse && attempt < 63 => held.push(server),
        Err(err) => panic!("bind udp {addr}: {err}"),
      }
    }
    unreachable!("dual-stack bind retry loop must return or panic")
  }

  async fn start_dual(
    core: NetCore<PlatDriver>,
    cfg: SrvCfg,
  ) -> (SocketAddr, ShutdownFlag, JoinHandle<()>) {
    let flag = ShutdownFlag::new();
    let (server, sock, addr) = bind_dual_stack(core, cfg, flag.clone());
    let (_, server_tls) = tls_pair();
    let h3 = H3Cfg::new(
      addr,
      ServerCfg {
        cfg: EndpointCfg::default().with_identity(DcidRoute::new(0, 0)),
        tls: server_tls,
      },
    );
    let app = Router::new().get("/ok", || async { Response::ok("ok") });
    let task = spawn_local(async move {
      server
        .serve_h3_with_sock(app, sock, h3)
        .await
        .expect("serve_h3");
    });
    (addr, flag, task)
  }

  #[test]
  fn h3_and_dual_stack_enforce_per_listener_and_global_max_conn() {
    #[cfg(target_os = "linux")]
    let _fd_guard = super::FD_LOCK.lock().expect("fd lock");
    let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("driver");
    let exec = Executor::new(Rc::clone(&driver));
    exec.block_on(Box::pin(async move {
      let core = NetCore::new(Rc::clone(&driver));
      let cfg = SrvCfg::new()
        .with_max_conn(2)
        .with_global_max_conn(3)
        .with_drain_timeout(Duration::from_millis(50));
      let (addr, flag, srv_task) = start_dual(core.clone(), cfg).await;

      // 1. H3 per-listener cap == 2: two idle sessions succeed, 3rd is rejected.
      let (h3_1, f1) = dial_h3(core.clone(), addr).await;
      let (h3_2, f2) = dial_h3(core.clone(), addr).await;
      assert_eq!(
        h3_1.request(head("/ok"), b"").await.expect("r1").status,
        200
      );
      assert_eq!(
        h3_2.request(head("/ok"), b"").await.expect("r2").status,
        200
      );

      let (h3_3, f3) = dial_quic(core.clone(), addr).await;
      wait_rejected(&h3_3).await;
      f3.set();

      // 2. Global cap == 3 shared with TCP: 2 H3 + 1 TCP fills global cap; 2nd TCP blocks.
      let tcp_1 = TcpStream::connect(core.clone(), addr).await.expect("tcp 1");
      let mut tcp_2 = TcpStream::connect(core.clone(), addr).await.expect("tcp 2");
      let (res, _) = tcp_2
        .write_all(b"GET /ok HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".as_slice())
        .await;
      res.expect("write tcp 2");
      let stall = timeout(Duration::from_millis(50), tcp_2.read(vec![0_u8; 64])).await;
      assert!(
        stall.is_err(),
        "global_max_conn == 3 must hold back 2nd TCP"
      );

      // 3. Releasing one H3 connection immediately restores capacity for both TCP and H3.
      let _ = h3_1.conn().close(h3_code::H3_NO_ERROR, b"done");
      f1.set();
      let buf = stall_recover(tcp_2).await;
      assert!(buf.starts_with("HTTP/1.1 200 OK"), "got {buf}");

      // Close tcp_1 so H3 now has 1 open (below per-listener 2 and global 3).
      drop(tcp_1);
      sleep(Duration::from_millis(20)).await;
      let (h3_4, f4) = dial_h3(core.clone(), addr).await;
      assert_eq!(
        h3_4.request(head("/ok"), b"").await.expect("r4").status,
        200
      );

      let _ = h3_2.conn().close(h3_code::H3_NO_ERROR, b"done");
      let _ = h3_4.conn().close(h3_code::H3_NO_ERROR, b"done");
      f2.set();
      f4.set();
      flag.set();
      let _ = timeout(Duration::from_secs(3), srv_task).await;
    }));
  }

  async fn stall_recover(mut tcp: TcpStream<PlatDriver>) -> String {
    let (res, buf) = timeout(Duration::from_secs(3), tcp.read(vec![0_u8; 256]))
      .await
      .expect("tcp 2 recover timeout");
    let n = res.expect("tcp 2 read");
    String::from_utf8(buf[..n].to_vec()).expect("utf8")
  }
}
