//! Regression tests for HI1_31: shared `real_ip` port parsing and the HTTP/2
//! server write timeout that closes a connection whose client stopped reading.

#![cfg(feature = "mw")]

use hio_srv::{
  Ctx, Router,
  mw::{RealIp, real_ip_of},
};
use hio_test_http::{request, run_once};

/// Handler echoing the resolved client IP.
async fn echo_ip(ctx: Ctx<()>) -> String {
  real_ip_of(&ctx).to_string()
}

#[test]
fn real_ip_rejects_port_zero_and_parses_valid_port() {
  let app = || {
    Router::new()
      .get("/hi", echo_ip)
      .layer(RealIp::new().trusted())
  };

  // A zero port is not a valid proxy address, so the header is rejected and the
  // connected peer remains the resolved client.
  for bad in ["1.2.3.4:0", "[2001:db8::1]:0"] {
    let resp = run_once(
      app(),
      &request("GET", "/hi", "x", &[("X-Real-IP", bad)], &[]),
    );
    assert_eq!(resp.text(), "127.0.0.1", "header {bad} must be rejected");
  }

  // A valid port is accepted and stripped down to the bare address.
  for (header, expected) in [
    ("1.2.3.4:443", "1.2.3.4"),
    ("[2001:db8::1]:443", "2001:db8::1"),
    ("1.2.3.4", "1.2.3.4"),
    ("[2001:db8::1]", "2001:db8::1"),
  ] {
    let resp = run_once(
      app(),
      &request("GET", "/hi", "x", &[("X-Real-IP", header)], &[]),
    );
    assert_eq!(resp.text(), expected, "header {header} must resolve");
  }
}

#[cfg(feature = "h2")]
mod h2_write_timeout {
  use core::{future::pending, time::Duration};
  use std::rc::Rc;

  use hio_buf::{LocalBuf, LocalBufMut, WriteRentExt};
  use hio_exec::{Executor, sleep, spawn_local, timeout};
  use hio_h2::{frame::PREFACE, hpack::HpackEncoder};
  use hio_mock::{ChaosCfg, MockDriver};
  use hio_net::NetCore;
  use hio_srv::{Response, Router, Server, SrvCfg, StreamBody};
  use hio_tcp::TcpStream;
  use hio_test_http::listen;
  use hio_trait::{AsyncReadRent, AsyncWriteRent, DriverCfg};

  /// Writes one HTTP/2 frame over a plain transport.
  async fn write_frame<S: AsyncWriteRent>(io: &mut S, kind: u8, flag: u8, id: u32, payload: &[u8]) {
    let mut out = Vec::with_capacity(9 + payload.len());
    out.push((payload.len() >> 16) as u8);
    out.push((payload.len() >> 8) as u8);
    out.push(payload.len() as u8);
    out.push(kind);
    out.push(flag);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(payload);
    let (res, _) = io.write_all(out).await;
    res.expect("frame write");
  }

  /// Encodes one GET request header block.
  fn encode_request(encoder: &mut HpackEncoder, path: &str) -> LocalBuf {
    let mut block = LocalBufMut::new();
    encoder.encode_header(&mut block, ":method", "GET");
    encoder.encode_header(&mut block, ":scheme", "http");
    encoder.encode_header(&mut block, ":path", path);
    encoder.encode_header(&mut block, ":authority", "localhost");
    block.freeze()
  }

  #[test]
  fn write_timeout_closes_stalled_client_connection() {
    // A small pipe high-water mark makes the server writer park as soon as the
    // client stops reading.
    let chaos = ChaosCfg::new(1).with_pipe_cap(2048);
    let (driver, _wake) = MockDriver::with_chaos(&DriverCfg::new(), chaos).expect("driver");
    let exec = Executor::with_driver_clock(Rc::clone(&driver));
    exec.block_on(async move {
      let core = NetCore::new(Rc::clone(&driver));
      let (listener, addr) = listen(&driver);
      let app = Router::new().get("/big", || async {
        let (tx, body) = StreamBody::channel(1);
        spawn_local(async move {
          let _ = tx.send(vec![b'x'; 64 * 1024]).await;
          // Keep the response stream open so the connection writer cannot
          // finish naturally while the client remains silent.
          pending::<()>().await;
        })
        .detach();
        Response::stream(body)
      });
      let cfg = SrvCfg::new().with_write_timeout(Some(Duration::from_millis(20)));
      let _server =
        spawn_local(async move { Server::with_listener(listener).cfg(cfg).serve(app).await });

      let mut tcp = TcpStream::connect(core.clone(), addr)
        .await
        .expect("h2c connect");
      let (res, _) = tcp.write_all(PREFACE.to_vec()).await;
      res.expect("preface");
      write_frame(&mut tcp, 0x4, 0x0, 0, &[]).await;

      let mut encoder = HpackEncoder::new();
      let block = encode_request(&mut encoder, "/big");
      write_frame(&mut tcp, 0x1, 0x5, 1, block.as_slice()).await;

      // Never read while the server fills the pipe; the virtual clock advances
      // past the write timeout and must close the server side.
      sleep(Duration::from_millis(100)).await;

      let mut closed = false;
      for _ in 0..16 {
        let buf = LocalBufMut::with_cap(8192);
        let Ok((res, _)) = timeout(Duration::from_millis(300), tcp.read(buf)).await else {
          break;
        };
        match res {
          Ok(0) | Err(_) => {
            closed = true;
            break;
          }
          Ok(_) => {}
        }
      }
      assert!(
        closed,
        "the server must close a connection whose write stalled past its timeout"
      );
    });
  }
}
