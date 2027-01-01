//! Regression tests for GV2 stream reclamation when callers use `recv_exact`
//! without issuing an extra zero-length `recv` for EOF (`Ok(0)`).

use core::future::Future;
use std::{net::SocketAddr, rc::Rc, time::Duration};

use hio_exec::{Executor, join, sleep, spawn_local, timeout};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_net::NetCore;
use hio_quic::{ClientCfg, Endpoint, EndpointCfg, Error as QuicErr, QuicConn, ServerCfg};
use hio_quic_core::transport::DEFAULT_MAX_STREAMS;
use hio_signal::ShutdownFlag;
use hio_trait::DriverCfg;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;
use rustls::{
  RootCertStore,
  pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
};

type TestRes = Result<(), String>;

const ALPN: &[u8] = b"anydb-rpc";
const SERVER_NAME: &str = "localhost";

fn run<F, Fut>(make: F) -> TestRes
where
  F: FnOnce(NetCore<PlatDriver>) -> Fut,
  Fut: Future<Output = TestRes>,
{
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).map_err(|e| e.to_string())?;
  let net = NetCore::new(Rc::clone(&driver));
  let fut = make(net);
  Executor::new(driver).block_on(Box::pin(fut))
}

fn any_addr() -> SocketAddr {
  SocketAddr::from(([127, 0, 0, 1], 0))
}

fn build_cfgs(
  server_ep_cfg: EndpointCfg,
  client_ep_cfg: EndpointCfg,
) -> Result<(ClientCfg, ServerCfg), String> {
  let cert = CertificateDer::from(hio_fixture::LOCALHOST_CERT_DER);
  let key = PrivateKeyDer::from(PrivatePkcs8KeyDer::from(hio_fixture::KEY_DER));
  let mut roots = RootCertStore::empty();
  roots.add(cert.clone()).map_err(|e| e.to_string())?;
  let client = ClientCfg::tls(client_ep_cfg, roots, &[ALPN]).map_err(|e| e.to_string())?;
  let server =
    ServerCfg::tls(server_ep_cfg, vec![cert], key, &[ALPN]).map_err(|e| e.to_string())?;
  Ok((client, server))
}

async fn run_exact_roundtrips(
  net: NetCore<PlatDriver>,
  initial_max_streams: u64,
  rounds: usize,
) -> TestRes {
  let ep_cfg = EndpointCfg::default()
    .with_max_stream(initial_max_streams, initial_max_streams)
    .with_drain_ms(50);
  let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg)?;

  let server =
    Rc::new(Endpoint::bind_server(net.clone(), any_addr(), server_cfg).map_err(|e| e.to_string())?);
  let client =
    Rc::new(Endpoint::bind_client(net, any_addr(), client_cfg).map_err(|e| e.to_string())?);
  let server_addr = server.local_addr().map_err(|e| e.to_string())?;

  let stop = ShutdownFlag::new();
  let server_loop = spawn_local({
    let ep = Rc::clone(&server);
    let flag = stop.clone();
    async move { ep.run(&flag).await }
  });
  let client_loop = spawn_local({
    let ep = Rc::clone(&client);
    let flag = stop.clone();
    async move { ep.run(&flag).await }
  });

  let accept_task = spawn_local(async move { server.accept().await });
  let client_conn = timeout(
    Duration::from_secs(5),
    client.connect(server_addr, SERVER_NAME),
  )
  .await
  .map_err(|_| "client connect timeout".to_owned())?
  .map_err(|e| e.to_string())?;
  let server_conn: QuicConn = timeout(Duration::from_secs(5), accept_task)
    .await
    .map_err(|_| "server accept timeout".to_owned())?
    .map_err(|e| format!("server accept task failed: {e}"))?
    .map_err(|e| e.to_string())?;

  let srv_conn_ref = server_conn.clone();
  let srv_worker = spawn_local(async move {
    for idx in 0..rounds {
      let stream = timeout(Duration::from_secs(5), srv_conn_ref.accept_bidi())
        .await
        .map_err(|_| format!("server accept_bidi timeout at {idx}"))?
        .map_err(|e| format!("server accept_bidi failed at {idx}: {e}"))?;
      let body = stream
        .recv_exact(4)
        .await
        .map_err(|e| format!("server recv_exact failed at {idx}: {e}"))?;
      stream
        .send_pair(&body, b"-ok", true)
        .await
        .map_err(|e| format!("server send_pair failed at {idx}: {e}"))?;
      // Drop stream directly without issuing an extra `recv` for Ok(0),
      // mirroring unary RPC server handlers.
      drop(stream);
    }
    Ok::<(), String>(())
  });

  assert_eq!(client_conn.peer_max_streams_bidi(), initial_max_streams);
  for idx in 0..rounds {
    let stream = match client_conn.try_open_bidi() {
      Ok(s) => s,
      Err(QuicErr::StreamLimit) => {
        return Err(format!(
          "hit Error::StreamLimit at round {idx} (peer_max={})",
          client_conn.peer_max_streams_bidi()
        ));
      }
      Err(err) => return Err(format!("try_open_bidi failed at round {idx}: {err}")),
    };
    let tag = (idx as u32).to_le_bytes();
    stream
      .send_pair(&tag, &[], true)
      .await
      .map_err(|e| format!("client send_pair failed at {idx}: {e}"))?;
    let resp = stream
      .recv_exact(7)
      .await
      .map_err(|e| format!("client recv_exact failed at {idx}: {e}"))?;
    if resp[..4] != tag || resp[4..] != *b"-ok" {
      return Err(format!("payload mismatch at round {idx}"));
    }
    // Drop client stream without extra EOF read; also wait briefly every batch
    // so server ACKs and MAX_STREAMS frames flow before credit exhausts.
    drop(stream);
    if idx % 16 == 15 {
      sleep(Duration::from_millis(2)).await;
    }
  }

  timeout(Duration::from_secs(10), srv_worker)
    .await
    .map_err(|_| "server worker timeout".to_owned())?
    .map_err(|e| format!("server worker join error: {e}"))??;

  // Wait briefly for trailing FIN ACK and MAX_STREAMS delivery.
  for _ in 0..100 {
    if client_conn.active_stream_cnt() == 0 && server_conn.active_stream_cnt() == 0 {
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }

  assert_eq!(client_conn.active_stream_cnt(), 0);
  assert_eq!(server_conn.active_stream_cnt(), 0);
  assert!(
    client_conn.peer_max_streams_bidi() > initial_max_streams,
    "expected MAX_STREAMS update above {initial_max_streams}, got {}",
    client_conn.peer_max_streams_bidi()
  );

  stop.set();
  let _ = timeout(Duration::from_secs(2), join(server_loop, client_loop)).await;
  Ok(())
}

#[test]
fn recv_exact_retires_streams_beyond_64_and_updates_max_streams() -> TestRes {
  run(|net| run_exact_roundtrips(net, 64, 600))
}

#[test]
fn recv_exact_retires_streams_beyond_default_max_streams() -> TestRes {
  const { assert!(DEFAULT_MAX_STREAMS >= 1024) };
  run(|net| {
    run_exact_roundtrips(
      net,
      DEFAULT_MAX_STREAMS,
      (DEFAULT_MAX_STREAMS as usize) + 128,
    )
  })
}

#[test]
fn cloned_and_split_handles_hold_stream_until_last_drop() -> TestRes {
  run(|net| async move {
    let ep_cfg = EndpointCfg::default().with_drain_ms(50);
    let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg)?;

    let server = Rc::new(
      Endpoint::bind_server(net.clone(), any_addr(), server_cfg).map_err(|e| e.to_string())?,
    );
    let client =
      Rc::new(Endpoint::bind_client(net, any_addr(), client_cfg).map_err(|e| e.to_string())?);
    let server_addr = server.local_addr().map_err(|e| e.to_string())?;

    let stop = ShutdownFlag::new();
    let server_loop = spawn_local({
      let ep = Rc::clone(&server);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let client_loop = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });

    let accept_task = spawn_local(async move { server.accept().await });
    let client_conn = client
      .connect(server_addr, SERVER_NAME)
      .await
      .map_err(|e| e.to_string())?;
    let server_conn = accept_task
      .await
      .map_err(|e| format!("accept task failed: {e}"))?
      .map_err(|e| e.to_string())?;

    let srv_task = spawn_local(async move {
      let s = server_conn.accept_bidi().await.map_err(|e| e.to_string())?;
      let req = s.recv_exact(4).await.map_err(|e| e.to_string())?;
      s.send_pair(&req, b"!", true)
        .await
        .map_err(|e| e.to_string())?;
      Ok::<(), String>(())
    });

    let stream = client_conn.try_open_bidi().map_err(|e| e.to_string())?;
    let clone = stream.clone();
    let (send, recv) = stream.split();
    send.send(b"ping").await.map_err(|e| e.to_string())?;
    send.finish().map_err(|e| e.to_string())?;
    drop(send);
    drop(stream);

    // Clone and recv are still alive, so reading EOF via `recv` must still succeed.
    let mut buf = [0_u8; 8];
    let n1 = recv.recv(&mut buf).await.map_err(|e| e.to_string())?;
    assert_eq!(&buf[..n1], b"ping!");
    let n2 = recv.recv(&mut buf).await.map_err(|e| e.to_string())?;
    assert_eq!(n2, 0);

    // Only after the last handle drops is the stream guaranteed released.
    drop(recv);
    drop(clone);
    srv_task
      .await
      .map_err(|e| format!("srv join failed: {e}"))??;
    for _ in 0..50 {
      if client_conn.active_stream_cnt() == 0 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client_conn.active_stream_cnt(), 0);

    stop.set();
    let _ = timeout(Duration::from_secs(2), join(server_loop, client_loop)).await;
    Ok(())
  })
}

/// A full peer window is reported as `StreamLimit`, and the same connection
/// reopens bidirectional streams as soon as the peer replenishes the credit.
#[test]
fn saturated_stream_credit_recovers_once_streams_retire() -> TestRes {
  run(|net| async move {
    let ep_cfg = EndpointCfg::default()
      .with_max_stream(2, 2)
      .with_drain_ms(50);
    let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg)?;
    let server = Rc::new(
      Endpoint::bind_server(net.clone(), any_addr(), server_cfg).map_err(|e| e.to_string())?,
    );
    let client =
      Rc::new(Endpoint::bind_client(net, any_addr(), client_cfg).map_err(|e| e.to_string())?);
    let server_addr = server.local_addr().map_err(|e| e.to_string())?;

    let stop = ShutdownFlag::new();
    let server_loop = spawn_local({
      let ep = Rc::clone(&server);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });
    let client_loop = spawn_local({
      let ep = Rc::clone(&client);
      let flag = stop.clone();
      async move { ep.run(&flag).await }
    });

    let accept_ep = Rc::clone(&server);
    let accept_task = spawn_local(async move { accept_ep.accept().await });
    let client_conn = timeout(
      Duration::from_secs(5),
      client.connect(server_addr, SERVER_NAME),
    )
    .await
    .map_err(|_| "client connect timeout".to_owned())?
    .map_err(|e| e.to_string())?;
    let server_conn: QuicConn = timeout(Duration::from_secs(5), accept_task)
      .await
      .map_err(|_| "server accept timeout".to_owned())?
      .map_err(|e| format!("server accept task failed: {e}"))?
      .map_err(|e| e.to_string())?;

    // Echo the two streams that fill the window plus the one opened after recovery.
    let srv_worker = spawn_local(async move {
      for idx in 0..3 {
        let stream = timeout(Duration::from_secs(5), server_conn.accept_bidi())
          .await
          .map_err(|_| format!("server accept_bidi timeout at {idx}"))?
          .map_err(|e| format!("server accept_bidi failed at {idx}: {e}"))?;
        let tag = stream
          .recv_exact(4)
          .await
          .map_err(|e| format!("server recv_exact failed at {idx}: {e}"))?;
        stream
          .send_pair(&tag, &[], true)
          .await
          .map_err(|e| format!("server send_pair failed at {idx}: {e}"))?;
        drop(stream);
      }
      Ok::<(), String>(())
    });

    let first = client_conn
      .try_open_bidi()
      .map_err(|e| format!("first open failed: {e}"))?;
    let second = client_conn
      .try_open_bidi()
      .map_err(|e| format!("second open failed: {e}"))?;
    if !matches!(client_conn.try_open_bidi(), Err(QuicErr::StreamLimit)) {
      return Err("expected StreamLimit once the peer window is full".to_owned());
    }

    for (idx, stream) in [&first, &second].into_iter().enumerate() {
      let tag = (idx as u32).to_le_bytes();
      stream
        .send_pair(&tag, &[], true)
        .await
        .map_err(|e| format!("client send_pair failed at {idx}: {e}"))?;
      let echo = stream
        .recv_exact(4)
        .await
        .map_err(|e| format!("client recv_exact failed at {idx}: {e}"))?;
      if echo != tag {
        return Err(format!("echo mismatch at {idx}"));
      }
    }
    drop(first);
    drop(second);

    let mut granted = client_conn.peer_max_streams_bidi();
    for _ in 0..200 {
      if granted > 2 {
        break;
      }
      sleep(Duration::from_millis(10)).await;
      granted = client_conn.peer_max_streams_bidi();
    }
    if granted <= 2 {
      return Err(format!(
        "expected a MAX_STREAMS grant above 2, got {granted}"
      ));
    }

    let reopened = client_conn
      .try_open_bidi()
      .map_err(|e| format!("reopen after grant failed: {e}"))?;
    reopened
      .send_pair(b"done", &[], true)
      .await
      .map_err(|e| format!("reopen send failed: {e}"))?;
    let echo = reopened
      .recv_exact(4)
      .await
      .map_err(|e| format!("reopen recv failed: {e}"))?;
    if echo != *b"done" {
      return Err("reopened stream echo mismatch".to_owned());
    }

    timeout(Duration::from_secs(10), srv_worker)
      .await
      .map_err(|_| "server worker timeout".to_owned())?
      .map_err(|e| format!("server worker join error: {e}"))??;

    stop.set();
    let _ = timeout(Duration::from_secs(2), join(server_loop, client_loop)).await;
    Ok(())
  })
}

/// After the peer restarts, the stale session dies on the negotiated idle
/// timeout and reports a dead connection, and a fresh session opens streams.
#[test]
fn peer_restart_closes_stale_connection_and_reopens_bidi() -> TestRes {
  run(|net| async move {
    let ep_cfg = EndpointCfg::default().with_idle_ms(500).with_drain_ms(50);
    let (client_cfg, server_cfg) = build_cfgs(ep_cfg.clone(), ep_cfg)?;

    let server = Rc::new(
      Endpoint::bind_server(net.clone(), any_addr(), server_cfg.clone())
        .map_err(|e| e.to_string())?,
    );
    let server_addr = server.local_addr().map_err(|e| e.to_string())?;
    let client = Rc::new(
      Endpoint::bind_client(net.clone(), any_addr(), client_cfg).map_err(|e| e.to_string())?,
    );

    let server_stop = ShutdownFlag::new();
    let client_stop = ShutdownFlag::new();
    let server_loop = spawn_local({
      let ep = Rc::clone(&server);
      let flag = server_stop.clone();
      async move { ep.run(&flag).await }
    });
    let client_loop = spawn_local({
      let ep = Rc::clone(&client);
      let flag = client_stop.clone();
      async move { ep.run(&flag).await }
    });

    let accept_ep = Rc::clone(&server);
    let accept_task = spawn_local(async move { accept_ep.accept().await });
    let stale = timeout(
      Duration::from_secs(5),
      client.connect(server_addr, SERVER_NAME),
    )
    .await
    .map_err(|_| "client connect timeout".to_owned())?
    .map_err(|e| e.to_string())?;
    let first_conn: QuicConn = timeout(Duration::from_secs(5), accept_task)
      .await
      .map_err(|_| "server accept timeout".to_owned())?
      .map_err(|e| format!("server accept task failed: {e}"))?
      .map_err(|e| e.to_string())?;
    if stale.is_closed() {
      return Err("fresh connection is already closed".to_owned());
    }

    // Peer restart: its loop stops and its state drops without a graceful close.
    server_stop.set();
    let _ = timeout(Duration::from_secs(2), server_loop).await;
    drop(first_conn);
    drop(server);

    let mut closed = false;
    for _ in 0..400 {
      if stale.is_closed() {
        closed = true;
        break;
      }
      sleep(Duration::from_millis(10)).await;
    }
    if !closed {
      return Err("stale connection stayed open after the peer restart".to_owned());
    }
    match stale.try_open_bidi() {
      Err(QuicErr::Closed | QuicErr::Draining) => {}
      Err(err) => return Err(format!("expected a dead-connection error, got {err}")),
      Ok(_) => return Err("stale connection still opens streams".to_owned()),
    }

    let restarted = Rc::new(
      Endpoint::bind_server(net.clone(), any_addr(), server_cfg).map_err(|e| e.to_string())?,
    );
    let restarted_addr = restarted.local_addr().map_err(|e| e.to_string())?;
    let restarted_stop = ShutdownFlag::new();
    let restarted_loop = spawn_local({
      let ep = Rc::clone(&restarted);
      let flag = restarted_stop.clone();
      async move { ep.run(&flag).await }
    });
    let accept_restarted = Rc::clone(&restarted);
    let accept_task = spawn_local(async move { accept_restarted.accept().await });
    let fresh = timeout(
      Duration::from_secs(5),
      client.connect(restarted_addr, SERVER_NAME),
    )
    .await
    .map_err(|_| "reconnect timeout".to_owned())?
    .map_err(|e| e.to_string())?;
    let restarted_conn = timeout(Duration::from_secs(5), accept_task)
      .await
      .map_err(|_| "restarted accept timeout".to_owned())?
      .map_err(|e| format!("restarted accept task failed: {e}"))?
      .map_err(|e| e.to_string())?;

    let echo = spawn_local(async move {
      let stream = restarted_conn
        .accept_bidi()
        .await
        .map_err(|e| e.to_string())?;
      let body = stream.recv_exact(4).await.map_err(|e| e.to_string())?;
      stream
        .send_pair(&body, &[], true)
        .await
        .map_err(|e| e.to_string())?;
      Ok::<(), String>(())
    });
    let stream = fresh
      .try_open_bidi()
      .map_err(|e| format!("reopen bidi failed: {e}"))?;
    stream
      .send_pair(b"ping", &[], true)
      .await
      .map_err(|e| format!("reopen send failed: {e}"))?;
    let echoed = stream
      .recv_exact(4)
      .await
      .map_err(|e| format!("reopen recv failed: {e}"))?;
    if echoed != *b"ping" {
      return Err("restarted session echo mismatch".to_owned());
    }
    timeout(Duration::from_secs(5), echo)
      .await
      .map_err(|_| "restarted echo timeout".to_owned())?
      .map_err(|e| format!("restarted echo join error: {e}"))??;

    restarted_stop.set();
    client_stop.set();
    let _ = timeout(Duration::from_secs(2), restarted_loop).await;
    let _ = timeout(Duration::from_secs(2), client_loop).await;
    Ok(())
  })
}
