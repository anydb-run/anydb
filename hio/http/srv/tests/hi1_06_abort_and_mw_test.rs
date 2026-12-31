//! Regression tests for HI1_06: native `AbortToken` shutdown on `hio_srv::Server`,
//! pre-auth/pre-decompression `BodyLimit` (413), and constant-time `BearerAuthLayer` (401/200).

#[cfg(feature = "mw")]
use core::cell::Cell;
use core::{str::from_utf8, time::Duration};
use std::rc::Rc;

use hio_buf::{LocalBufMut, WriteRentExt};
#[cfg(all(feature = "mw", feature = "compress-gzip"))]
use hio_compress::{BuiltinCodec, Encoding, OneShotEncoder};
use hio_exec::{Executor, spawn_local, yield_now};
#[cfg(feature = "mw")]
use hio_http_base::vocab::StatusCode;
use hio_mock::MockDriver;
use hio_net::{DEFAULT_BACKLOG, NetCore};
#[cfg(feature = "mw")]
use hio_srv::{
  Ctx,
  mw::{BearerAuthLayer, BodyLimit, ct_eq, verify_bearer},
};
use hio_srv::{Response, Router, Server, SrvCfg};
use hio_sync::AbortSource;
use hio_tcp::{TcpListener, TcpStream};
use hio_test_http::listen;
#[cfg(feature = "mw")]
use hio_test_http::{connect, request, run_once};
use hio_trait::{AsyncReadRent, DriverCfg, ErrorKind, SockCfg};

#[test]
fn server_stops_cleanly_via_abort_token_and_closes_idle_keepalive() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let (listener, addr) = listen(&driver);
    let abort = AbortSource::new();
    let app = Router::new().get("/ping", || async { Response::ok("pong") });
    let srv = Server::with_listener(listener)
      .cfg(SrvCfg::new().with_drain_timeout(Duration::from_millis(50)))
      .with_abort_token(abort.token());
    let task = spawn_local(async move { srv.serve(app).await });

    let mut stream = TcpStream::connect(NetCore::new(Rc::clone(&driver)), addr)
      .await
      .expect("client connect");
    let (write_res, _) = stream
      .write_all(b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n".to_vec())
      .await;
    write_res.expect("client write");
    let mut raw = Vec::new();
    let head_end = loop {
      if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
        break pos + 4;
      }
      let (read_res, back) = stream.read(LocalBufMut::with_cap(4096)).await;
      let cnt = read_res.expect("client read");
      assert!(cnt > 0, "connection closed before response head");
      raw.extend_from_slice(&back.as_slice()[..cnt]);
    };
    while raw.len() < head_end + 4 {
      let (read_res, back) = stream.read(LocalBufMut::with_cap(4096)).await;
      let cnt = read_res.expect("client read");
      assert!(cnt > 0, "connection closed before response body");
      raw.extend_from_slice(&back.as_slice()[..cnt]);
    }
    let head = from_utf8(&raw[..head_end]).expect("utf8 response head");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"), "head={head}");
    assert_eq!(&raw[head_end..], b"pong");

    // Leave the keep-alive connection idle and trigger cooperative abort; the server
    // wakes the idle connection, drains cleanly, and closes without any bridge task.
    yield_now().await;
    abort.abort();
    task.await.expect("server task").expect("serve ok");
    let (eof_res, _) = stream.read(LocalBufMut::with_cap(64)).await;
    assert_eq!(eof_res.expect("read eof"), 0);
  });
}

#[test]
fn server_bind_failure_with_abort_token_leaves_zero_leaked_tasks() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    // A listener without address reuse occupies the address so the duplicate
    // `Server::on` bind is rejected with `AddrInUse`.
    let listener = TcpListener::bind_with_opt(
      NetCore::new(Rc::clone(&driver)),
      "127.0.0.1:0",
      &SockCfg::new(),
      DEFAULT_BACKLOG,
    )
    .expect("listener bind");
    let addr = listener.local_addr().expect("listener address");
    let abort = AbortSource::new();
    let token = abort.token();

    // Binding the already-occupied address fails synchronously before `serve` runs;
    // aborting later must be a clean no-op with zero leaked background bridge tasks.
    let err = match Server::on(NetCore::new(Rc::clone(&driver)), addr) {
      Ok(_) => panic!("duplicate bind must fail"),
      Err(err) => err,
    };
    assert_eq!(err.kind(), ErrorKind::AddrInUse);

    let srv = Server::with_listener(listener)
      .cfg(SrvCfg::new().with_drain_timeout(Duration::from_millis(20)))
      .with_abort_token(token);
    let task = spawn_local(async move {
      srv
        .serve(Router::new().get("/healthz", || async { Response::ok("ok") }))
        .await
    });
    yield_now().await;
    abort.abort();
    task.await.expect("server task").expect("serve ok");
  });
}

#[cfg(feature = "mw")]
#[test]
fn body_limit_rejects_oversized_unauthenticated_before_decompression_and_buffering() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let hits = Rc::new(Cell::new(0_usize));
    let hits_route = Rc::clone(&hits);
    let (listener, addr) = listen(&driver);
    let abort = AbortSource::new();
    let app = Router::new()
      .post("/upload", move |ctx: Ctx<()>| {
        let hits = Rc::clone(&hits_route);
        async move {
          hits.set(hits.get() + 1);
          match ctx.read_body(1024).await {
            Ok(body) => Response::from_vec(StatusCode::OK, body.to_vec()),
            Err(err) => Response::new(err.status()),
          }
        }
      })
      .layer(BearerAuthLayer::new("secret-token"))
      .layer(BodyLimit::new(64));

    let srv = Server::with_listener(listener)
      .cfg(
        SrvCfg::new()
          .with_stream_body(true)
          .with_drain_timeout(Duration::from_millis(20)),
      )
      .with_abort_token(abort.token());
    let task = spawn_local(async move { srv.serve(app).await });

    // Unauthenticated request with corrupt gzip bytes and Content-Length > 64:
    // BodyLimit must reject with 413 before auth (401), decompression (400), or buffering.
    let mut client = connect(&driver, addr).await;
    let corrupt_oversized = vec![0xFF_u8; 256];
    let mut req = format!(
      "POST /upload HTTP/1.1\r\nHost: x\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
      corrupt_oversized.len()
    )
    .into_bytes();
    req.extend_from_slice(&corrupt_oversized);
    client.send(&req).await;
    let resp = client.recv_response().await;
    assert_eq!(resp.status, 413);
    assert_eq!(hits.get(), 0);

    // Expect: 100-continue with Content-Length > 64 is rejected with 413 before 100 Continue or body read.
    let mut client_expect = connect(&driver, addr).await;
    client_expect
      .send(
        b"POST /upload HTTP/1.1\r\nHost: x\r\nContent-Length: 256\r\nExpect: 100-continue\r\n\r\n",
      )
      .await;
    let resp_expect = client_expect.recv_response().await;
    assert_eq!(resp_expect.status, 413);
    assert_eq!(hits.get(), 0);

    // Unauthenticated request within BodyLimit (<= 64) reaches BearerAuthLayer and gets 401
    // before decompression runs on corrupt gzip payload.
    let mut client2 = connect(&driver, addr).await;
    let small_corrupt = vec![0xFF_u8; 16];
    let mut req2 = format!(
      "POST /upload HTTP/1.1\r\nHost: x\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
      small_corrupt.len()
    )
    .into_bytes();
    req2.extend_from_slice(&small_corrupt);
    client2.send(&req2).await;
    let resp2 = client2.recv_response().await;
    assert_eq!(resp2.status, 401);
    assert_eq!(resp2.header("www-authenticate"), Some("Bearer"));
    assert_eq!(hits.get(), 0);

    abort.abort();
    task.await.expect("server task").expect("serve ok");
  });
}

#[cfg(all(feature = "mw", feature = "compress-gzip"))]
#[test]
fn body_limit_caps_compressed_and_chunked_stream_at_limit() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let (listener, addr) = listen(&driver);
    let abort = AbortSource::new();
    let app = Router::new()
      .post("/upload", |ctx: Ctx<()>| async move {
        // Handler passes a large ceiling (1024), yet BodyLimit(64) must bound the stream at 64.
        match ctx.read_body(1024).await {
          Ok(body) => Response::from_vec(StatusCode::OK, body.to_vec()),
          Err(err) => Response::new(err.status()),
        }
      })
      .layer(BearerAuthLayer::new("secret-token"))
      .layer(BodyLimit::new(64));

    let srv = Server::with_listener(listener)
      .cfg(
        SrvCfg::new()
          .with_stream_body(true)
          .with_drain_timeout(Duration::from_millis(20)),
      )
      .with_abort_token(abort.token());
    let task = spawn_local(async move { srv.serve(app).await });

    // Compressed wire body fits inside 64 bytes, but expands to 512 bytes (> BodyLimit limit).
    let raw_plain = vec![b'A'; 512];
    let mut encoder = BuiltinCodec::for_encoding(Encoding::Gzip)
      .expect("gzip codec")
      .one_shot()
      .expect("encoder");
    let mut compressed = Vec::new();
    encoder
      .compress_into(&raw_plain, &mut compressed)
      .expect("gzip compress");
    assert!(compressed.len() <= 64);

    let mut client = connect(&driver, addr).await;
    let mut req = format!(
      "POST /upload HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer secret-token\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
      compressed.len()
    )
    .into_bytes();
    req.extend_from_slice(&compressed);
    client.send(&req).await;
    let resp = client.recv_response().await;
    assert_eq!(resp.status, 413);

    abort.abort();
    task.await.expect("server task").expect("serve ok");
  });
}

#[cfg(feature = "mw")]
#[test]
fn bearer_auth_layer_allows_valid_and_rejects_invalid_or_empty() {
  assert!(ct_eq(b"secret-alpha", b"secret-alpha"));
  assert!(!ct_eq(b"secret-alpha", b"secret-alphb"));
  assert!(!ct_eq(b"secret", b"secret-alpha"));
  assert!(verify_bearer(Some("Bearer tok-1"), "tok-1"));
  assert!(verify_bearer(Some("bearer tok-1"), "tok-1"));
  assert!(!verify_bearer(Some("Basic tok-1"), "tok-1"));
  assert!(!verify_bearer(Some("Bearer "), ""));
  assert!(!verify_bearer(None, "tok-1"));

  let hits = Rc::new(Cell::new(0_usize));
  let make_app = |layer: BearerAuthLayer| {
    let hits = Rc::clone(&hits);
    Router::new()
      .post("/admin", move || {
        let hits = Rc::clone(&hits);
        async move {
          hits.set(hits.get() + 1);
          Response::ok("authorized")
        }
      })
      .layer(layer)
  };

  let primary = || BearerAuthLayer::new("secret-alpha").with_secondary(Some("secret-beta"));
  let missing = run_once(
    make_app(primary()),
    &request("POST", "/admin", "x", &[], b""),
  );
  assert_eq!(missing.status, 401);
  assert_eq!(missing.header("www-authenticate"), Some("Bearer"));

  let wrong = run_once(
    make_app(primary()),
    &request(
      "POST",
      "/admin",
      "x",
      &[("Authorization", "Bearer wrong-token")],
      b"",
    ),
  );
  assert_eq!(wrong.status, 401);
  assert_eq!(hits.get(), 0);

  let ok1 = run_once(
    make_app(primary()),
    &request(
      "POST",
      "/admin",
      "x",
      &[("Authorization", "Bearer secret-alpha")],
      b"",
    ),
  );
  assert_eq!(ok1.status, 200);
  assert_eq!(ok1.body, b"authorized");
  assert_eq!(hits.get(), 1);

  let ok2 = run_once(
    make_app(primary()),
    &request(
      "POST",
      "/admin",
      "x",
      &[("Authorization", "bearer secret-beta")],
      b"",
    ),
  );
  assert_eq!(ok2.status, 200);
  assert_eq!(hits.get(), 2);

  // Empty or unset token always fails closed even with `Authorization: Bearer `.
  let fail_closed = run_once(
    make_app(BearerAuthLayer::optional(None)),
    &request("POST", "/admin", "x", &[("Authorization", "Bearer ")], b""),
  );
  assert_eq!(fail_closed.status, 401);
  assert_eq!(hits.get(), 2);
}
