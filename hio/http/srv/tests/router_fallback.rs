//! Router fallback and compact path matching (`HG1_40`).

use core::time::Duration;
use std::rc::Rc;

use hio_exec::{Executor, spawn_local};
use hio_http_base::vocab::StatusCode;
use hio_mock::MockDriver;
use hio_signal::ShutdownFlag;
use hio_srv::{Ctx, Response, Router, Server, SrvCfg};
use hio_test_http::{connect, listen};
use hio_trait::{DriverCfg, SignalKind};

#[test]
fn fallback_answers_only_unmatched_requests() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let (listener, addr) = listen(&driver);
    let flag = ShutdownFlag::new();
    let app = Router::new()
      .get("/hit/:id/more", |ctx: Ctx<()>| async move {
        Response::ok(format!("hit {}", ctx.param("id").unwrap_or("")).into_bytes())
      })
      // A route that answers `404` itself is a match, so the fallback must leave
      // its response alone.
      .get("/own404", || async {
        Response::text(StatusCode::NOT_FOUND, "own")
      })
      .fallback(|| async { Response::text(StatusCode::NOT_FOUND, "fallback") });
    let srv = Server::with_listener(listener)
      .cfg(SrvCfg::new().with_drain_timeout(Duration::from_millis(100)))
      .with_shutdown_flag(flag);
    let task = spawn_local(async move { srv.serve(app).await });

    let mut client = connect(&driver, addr).await;
    client
      .send(b"GET /hit/7/more HTTP/1.1\r\nHost: x\r\n\r\n")
      .await;
    let hit = client.recv_response().await;
    assert_eq!(hit.status, 200);
    assert_eq!(hit.body, b"hit 7");

    // A pattern that shares the literal prefix but differs in a later segment
    // must not capture.
    client
      .send(b"GET /hit/7/other HTTP/1.1\r\nHost: x\r\n\r\n")
      .await;
    let miss = client.recv_response().await;
    assert_eq!(miss.status, 404);
    assert_eq!(miss.body, b"fallback");

    client
      .send(b"GET /own404 HTTP/1.1\r\nHost: x\r\n\r\n")
      .await;
    let own = client.recv_response().await;
    assert_eq!(own.status, 404);
    assert_eq!(own.body, b"own");

    driver.inject_signal(SignalKind::Terminate);
    task.await.expect("server task").expect("serve");
  });
}
