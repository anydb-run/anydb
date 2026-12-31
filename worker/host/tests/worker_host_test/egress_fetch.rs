use std::{
  cell::Cell,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_spi_worker::{FetchHost, SocketHost, SocketStream, WorkerErr, WorkerMethod, WorkerReq};
use anydb_worker_host::{EgressDeadline, EgressPolicy, HioFetchHost, HioSocketHost};
use hio::{current_net_core, tcp};
use hio_buf::WriteRentExt;
use hio_cert::{bundle::server_config_builder, client::client_config_builder};
use hio_exec::{Either, select, sleep, timeout};
use hio_tls::{TlsAcceptor, TlsConnector};
use hio_trait::{AsyncReadRent, AsyncWriteRent, Clock, MockClock};
use rcgen::generate_simple_self_signed;
use rustls::{
  RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

#[test]
fn egress_policy_blocks_ssrf_and_enforces_allowlist() {
  let strict = EgressPolicy::strict();
  for denied in [
    "127.0.0.1",
    "::1",
    "localhost",
    "10.0.0.1",
    "192.168.1.5",
    "169.254.169.254",
    "metadata.google.internal",
  ] {
    assert!(
      matches!(strict.check_host(denied), Err(WorkerErr::EgressDenied(_))),
      "expected EgressDenied for {denied}"
    );
  }
  assert_eq!(strict.check_host("example.com"), Ok(()));

  let allow = EgressPolicy::strict().with_allow_host(".aliyuncs.com");
  assert_eq!(allow.check_host("cdn.aliyuncs.com"), Ok(()));
  assert_eq!(allow.check_host("aliyuncs.com"), Ok(()));
  assert!(matches!(
    allow.check_host("evil.com"),
    Err(WorkerErr::EgressDenied(_))
  ));

  // Re-resolution guard validates every returned address before any dial.
  assert_eq!(
    strict.check_resolved("example.com", &["93.184.216.34".parse().unwrap()]),
    Ok(())
  );
  for resolved_denied in ["127.0.0.1", "169.254.169.254", "100.64.0.1"] {
    assert!(
      matches!(
        strict.check_resolved("example.com", &[resolved_denied.parse().unwrap()]),
        Err(WorkerErr::EgressDenied(_))
      ),
      "expected EgressDenied for {resolved_denied}"
    );
  }
}

#[hio::test]
async fn denied_target_never_opens_a_tcp_connection() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  let dial_cnt = Rc::new(Cell::new(0_u32));
  let dial_cnt_srv = Rc::clone(&dial_cnt);
  let srv = hio::spawn_local(async move {
    if timeout(Duration::from_millis(120), listener.accept())
      .await
      .is_ok()
    {
      dial_cnt_srv.set(dial_cnt_srv.get() + 1);
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::strict(), 2).unwrap();
  let res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/denied")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(res, Err(WorkerErr::EgressDenied(_))));
  let socket = HioSocketHost::new(EgressPolicy::strict());
  let res = socket
    .connect_tcp("127.0.0.1", port, Duration::from_secs(1))
    .await;
  assert!(matches!(res, Err(WorkerErr::EgressDenied(_))));
  hio_exec::sleep(Duration::from_millis(80)).await;
  assert_eq!(dial_cnt.get(), 0);
  let _ = srv.await;
}

#[hio::test]
async fn redirect_and_total_timeout_budget_are_monotonic() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();
  // Stops the accept loop once the client side is done, so a short-circuiting
  // timeout that dials fewer hops can never leave the server parked in accept.
  let done = Rc::new(Cell::new(false));
  let done_srv = Rc::clone(&done);
  let srv = hio::spawn_local(async move {
    loop {
      let wait_done = async {
        while !done_srv.get() {
          sleep(Duration::from_millis(10)).await;
        }
      };
      let mut sock = match select(listener.accept(), wait_done).await {
        Either::Left(Ok((sock, _))) => sock,
        Either::Left(Err(_)) | Either::Right(()) => break,
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let text = String::from_utf8_lossy(&buf);
        if text.starts_with("GET /slow_redir ") {
          sleep(Duration::from_millis(80)).await;
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: /slow\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else if text.starts_with("GET /deny_redir ") {
          let _ = sock
            .write_all(
              b"HTTP/1.1 302 Found\r\nLocation: http://10.0.0.1/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                .to_vec(),
            )
            .await;
        } else {
          sleep(Duration::from_millis(150)).await;
          let _ = sock
            .write_all(
              b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow".to_vec(),
            )
            .await;
        }
        let _ = sock.flush().await;
      });
    }
  });
  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 3).unwrap();
  let started = Instant::now();
  let res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/slow_redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_millis(120),
      1024,
    )
    .await;
  let elapsed = started.elapsed();
  assert_eq!(res, Err(WorkerErr::Timeout));
  // The shared budget must not reset for the redirected hop.
  assert!(elapsed < Duration::from_millis(190));

  let denied = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/deny_redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(1),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));
  done.set(true);
  let _ = srv.await;
  let deadline = EgressDeadline::new(Duration::from_millis(60));
  let remain = deadline.remaining().unwrap();
  assert!(remain <= Duration::from_millis(60));
  sleep(Duration::from_millis(70)).await;
  assert_eq!(deadline.remaining(), Err(WorkerErr::Timeout));
}

#[hio::test]
async fn fetch_host_get_body_cap_redirect_timeout_and_ssrf() {
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let port = listener.local_addr().unwrap().port();

  let srv = hio::spawn_local(async move {
    for _ in 0..5 {
      let Ok((mut sock, _)) = listener.accept().await else {
        break;
      };
      hio::spawn_local(async move {
        let (res, buf) = sock.read(vec![0_u8; 4096]).await;
        if res.is_err() {
          return;
        }
        let req_text = String::from_utf8_lossy(&buf);
        let resp = if req_text.starts_with("GET /ok ") {
          "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
        } else if req_text.starts_with("GET /big ") {
          "HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\n0123456789012345678901234567890123456789012345678901234567890123"
        } else if req_text.starts_with("GET /redir ") {
          "HTTP/1.1 302 Found\r\nLocation: /ok\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        } else {
          sleep(Duration::from_millis(300)).await;
          "HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nslow"
        };
        let _ = sock.write_all(resp.as_bytes().to_vec()).await;
        let _ = sock.flush().await;
      });
    }
  });

  // Strict policy denies loopback immediately.
  let strict_fetch = HioFetchHost::new(EgressPolicy::strict(), 2).unwrap();
  let denied = strict_fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/ok")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await;
  assert!(matches!(denied, Err(WorkerErr::EgressDenied(_))));

  let fetch = HioFetchHost::new(EgressPolicy::loopback_only(), 2).unwrap();
  // Normal GET.
  let ok_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/ok")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(ok_res.status, 200);
  assert_eq!(ok_res.body, b"hello");

  // Body cap triggers BodyTooLarge.
  let big_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/big")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      16,
    )
    .await;
  assert_eq!(big_res, Err(WorkerErr::BodyTooLarge { limit: 16 }));

  // Redirect hop validated and followed to /ok.
  let redir_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/redir")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_secs(2),
      1024,
    )
    .await
    .unwrap();
  assert_eq!(redir_res.status, 200);
  assert_eq!(redir_res.body, b"hello");

  // Slow endpoint triggers Timeout.
  let slow_res = fetch
    .fetch(
      WorkerReq {
        method: WorkerMethod::Get,
        url: Box::from(format!("http://127.0.0.1:{port}/slow")),
        header_li: Vec::new(),
        body: Vec::new(),
      },
      Duration::from_millis(50),
      1024,
    )
    .await;
  assert_eq!(slow_res, Err(WorkerErr::Timeout));

  let _ = srv.await;
}

#[hio::test]
async fn socket_host_tcp_half_close_and_tls() {
  // Plain TCP loopback echo + half-close.
  let listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let tcp_port = listener.local_addr().unwrap().port();
  let tcp_srv = hio::spawn_local(async move {
    let (mut sock, _) = listener.accept().await.unwrap();
    let mut received = Vec::new();
    loop {
      let (res, buf) = sock.read(vec![0_u8; 64]).await;
      let n = res.unwrap();
      if n == 0 {
        break;
      }
      received.extend_from_slice(&buf[..n]);
    }
    let _ = sock.write_all(received).await;
    let _ = sock.flush().await;
  });

  let dialer = HioSocketHost::new(EgressPolicy::loopback_only());
  let mut stream = dialer
    .connect_tcp("127.0.0.1", tcp_port, Duration::from_secs(2))
    .await
    .unwrap();
  stream
    .write_all(b"ping-half-close", Duration::from_secs(2))
    .await
    .unwrap();
  stream.shutdown_write().await.unwrap();
  let echoed = stream.read(64, Duration::from_secs(2)).await.unwrap();
  assert_eq!(echoed, b"ping-half-close");
  let _ = tcp_srv.await;

  // Direct TLS loopback handshake using rcgen self-signed cert.
  let cert = generate_simple_self_signed(vec![String::from("localhost")]).unwrap();
  let cert_der = cert.cert.der().to_vec();
  let key_der = cert.signing_key.serialize_der();

  let server_cfg = server_config_builder()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
      vec![CertificateDer::from(cert_der.clone())],
      PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
    )
    .unwrap();
  let mut roots = RootCertStore::empty();
  roots.add(CertificateDer::from(cert_der)).unwrap();
  let client_cfg = client_config_builder()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();

  let tls_listener = tcp::listen((Ipv4Addr::LOCALHOST, 0)).unwrap();
  let tls_port = tls_listener.local_addr().unwrap().port();
  let acceptor = TlsAcceptor::new(server_cfg.into(), current_net_core().shared_pool());
  let tls_srv = hio::spawn_local(async move {
    let (sock, _) = tls_listener.accept().await.unwrap();
    let mut tls = acceptor.accept(sock).await.unwrap();
    let (res, buf) = tls.read(vec![0_u8; 32]).await;
    let n = res.unwrap();
    let _ = tls.write_all(buf[..n].to_vec()).await;
    let _ = tls.flush().await;
  });

  let tls_dialer = HioSocketHost::new(EgressPolicy::loopback_only()).with_tls(TlsConnector::new(
    client_cfg.into(),
    current_net_core().shared_pool(),
  ));
  let mut tls_stream = tls_dialer
    .connect_tls("localhost", tls_port, Duration::from_secs(2))
    .await
    .unwrap();
  tls_stream
    .write_all(b"secure-hi", Duration::from_secs(2))
    .await
    .unwrap();
  let tls_reply = tls_stream.read(32, Duration::from_secs(2)).await.unwrap();
  assert_eq!(tls_reply, b"secure-hi");
  let _ = tls_srv.await;
}

#[test]
fn r2l1_05_blocks_reserved_doc_and_ipv6_transition_prefixes() {
  let strict = EgressPolicy::strict();
  for denied in [
    "198.51.100.1",
    "203.0.113.1",
    "::169.254.169.254",
    "::127.0.0.1",
    "64:ff9b::169.254.169.254",
    "64:ff9b:1::10.0.0.1",
    "2001::1",
    "2002:a9fe:a9fe::1",
    "::",
    "::ffff:198.51.100.1",
    "::ffff:169.254.169.254",
    "::ffff:10.0.0.1",
  ] {
    assert!(
      matches!(strict.check_host(denied), Err(WorkerErr::EgressDenied(_))),
      "expected EgressDenied for {denied}"
    );
  }
  for allowed in [
    "93.184.216.34",
    "2606:4700:4700::1111",
    "2001:4860:4860::8888",
  ] {
    assert_eq!(
      strict.check_host(allowed),
      Ok(()),
      "expected public address {allowed} to pass"
    );
  }

  let loopback = EgressPolicy::loopback_only();
  assert_eq!(loopback.check_host("127.0.0.1"), Ok(()));
  assert_eq!(loopback.check_host("::1"), Ok(()));
  assert!(matches!(
    loopback.check_host("::169.254.169.254"),
    Err(WorkerErr::EgressDenied(_))
  ));
  assert!(matches!(
    loopback.check_host("::127.0.0.1"),
    Err(WorkerErr::EgressDenied(_))
  ));
}

#[test]
fn egress_deadline_runs_on_deterministic_mock_clock() {
  let clock = MockClock::new(1_000);
  let deadline = EgressDeadline::from_timeout_at(&clock, Duration::from_millis(20));
  assert_eq!(
    deadline.remaining_at(&clock).unwrap(),
    Duration::from_millis(20)
  );
  clock.advance(Duration::from_millis(19));
  assert_eq!(
    deadline.remaining_at(&clock).unwrap(),
    Duration::from_millis(1)
  );
  clock.advance(Duration::from_millis(1));
  assert_eq!(deadline.remaining_at(&clock), Err(WorkerErr::Timeout));
  assert_eq!(Clock::now_ns(&clock), 20_001_000);
}
