//! Regression tests for `hio_srv` compression/decompression offload and buffer bounds (`HG1_32`).

#![cfg(feature = "compress")]

use core::{cell::Cell, iter::repeat_n, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use hio_compress::{
  BuiltinCodec, Codec, CodecChain, CompressError, DecodeLimit, DecodeStep, Encoding, NoCodec,
  OneShotEncoder, StreamDecoder, StreamEncoder,
};
use hio_exec::{Executor, spawn_local, yield_now};
use hio_http_base::vocab::StatusCode;
use hio_mock::MockDriver;
use hio_signal::ShutdownFlag;
use hio_srv::{CompressCfg, CompressLayer, Ctx, Response, Router, Server, Service, SrvCfg};
use hio_test_http::{connect, listen};
use hio_trait::{DriverCfg, SignalKind};

/// Decodes one payload with the coding named on the wire.
fn decode_with(encoding: Encoding, body: &[u8]) -> Vec<u8> {
  let mut decoder = BuiltinCodec::for_encoding(encoding)
    .expect("built-in codec")
    .decoder(DecodeLimit::new())
    .expect("decoder");
  let mut out = Vec::new();
  decoder.push(body, &mut out).expect("decode push");
  decoder.finish(&mut out).expect("decode finish");
  out
}

/// Builds a large compressible payload above the offload threshold.
fn large_compressible(len: usize) -> Vec<u8> {
  let pattern = b"hio_srv_async_offload_compression_payload_0123456789abcdef_";
  pattern.iter().copied().cycle().take(len).collect()
}

/// Runs `app` until `check` completes, then drains cleanly.
async fn serve_one<C: Service<()> + 'static>(
  driver: &Rc<MockDriver>,
  cfg: SrvCfg,
  app: Router<(), C>,
  check: impl AsyncFnOnce(SocketAddr),
) {
  let (listener, addr) = listen(driver);
  let flag = ShutdownFlag::new();
  let task = spawn_local({
    let flag = flag.clone();
    async move {
      Server::with_listener(listener)
        .cfg(cfg.with_drain_timeout(Duration::from_millis(100)))
        .with_shutdown_flag(flag)
        .serve(app)
        .await
    }
  });
  check(addr).await;
  driver.inject_signal(SignalKind::Terminate);
  task.await.expect("server task").expect("serve");
}

#[test]
fn h1_large_response_compression_offloads_cleanly() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let payload = large_compressible(512 * 1024);
    let expected = payload.clone();
    let app = Router::new()
      .get("/big", move || {
        let payload = payload.clone();
        async move {
          Response::from_vec(StatusCode::OK, payload).header("content-type", "text/plain")
        }
      })
      .get("/ping", || async { Response::ok("pong") });

    serve_one(&driver, SrvCfg::new(), app, async |addr| {
      let mut big_client = connect(&driver, addr).await;
      let mut ping_client = connect(&driver, addr).await;

      big_client
        .send(b"GET /big HTTP/1.1\r\nHost: x\r\nAccept-Encoding: zstd\r\n\r\n")
        .await;
      ping_client
        .send(b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n")
        .await;

      let ping_resp = ping_client.recv_response().await;
      assert_eq!(ping_resp.status, 200);
      assert_eq!(ping_resp.body, b"pong");

      let big_resp = big_client.recv_response().await;
      assert_eq!(big_resp.status, 200);
      assert_eq!(big_resp.header("content-encoding"), Some("zstd"));
      assert!(big_resp.body.len() < expected.len());
      assert_eq!(decode_with(Encoding::Zstd, &big_resp.body), expected);
    })
    .await;
  });
}

#[test]
fn h1_large_request_decompression_offloads_cleanly() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let app = Router::new()
      .post("/echo", |ctx: Ctx<()>| async move {
        Response::from_vec(StatusCode::OK, ctx.body().to_vec())
      })
      .get("/ping", || async { Response::ok("pong") });

    serve_one(&driver, SrvCfg::new(), app, async |addr| {
      let mut big_client = connect(&driver, addr).await;
      let mut ping_client = connect(&driver, addr).await;

      // Pseudo-random plaintext keeps the compressed body above the 16 KiB
      // decompression offload threshold.
      let mut state = 0x1234_5678_9abc_def0_u64;
      let expected: Vec<u8> = (0..64 * 1024)
        .map(|_| {
          state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
          (state >> 24) as u8
        })
        .collect();
      let mut encoder = BuiltinCodec::for_encoding(Encoding::Zstd)
        .expect("built-in codec")
        .one_shot()
        .expect("one-shot encoder");
      let mut coded = Vec::new();
      encoder
        .compress_into(&expected, &mut coded)
        .expect("encode");
      assert!(coded.len() >= 16 * 1024, "compressed body stays large");

      let mut req = format!(
        "POST /echo HTTP/1.1\r\nHost: x\r\nContent-Encoding: zstd\r\nContent-Length: {}\r\n\r\n",
        coded.len()
      )
      .into_bytes();
      req.extend_from_slice(&coded);
      big_client.send(&req).await;
      ping_client
        .send(b"GET /ping HTTP/1.1\r\nHost: x\r\n\r\n")
        .await;

      let ping_resp = ping_client.recv_response().await;
      assert_eq!(ping_resp.status, 200);
      assert_eq!(ping_resp.body, b"pong");

      let echo_resp = big_client.recv_response().await;
      assert_eq!(echo_resp.status, 200);
      assert_eq!(echo_resp.body, expected);
    })
    .await;
  });
}

/// Custom test coding that yields cooperatively on large buffered bodies.
const RLE: Encoding = Encoding::Custom("x-rle");
const RLE_PREF: &[Encoding] = &[RLE];

#[derive(Clone, Copy, Debug, Default)]
struct RleCodec;

impl Codec for RleCodec {
  type OneShot = RleEnc;
  type Stream = RleEnc;
  type Decoder = RleDec;

  fn one_shot(&self) -> Result<Self::OneShot, CompressError> {
    Ok(RleEnc)
  }

  fn stream(&self) -> Result<Self::Stream, CompressError> {
    Ok(RleEnc)
  }

  fn decoder(&self, limit: DecodeLimit) -> Result<Self::Decoder, CompressError> {
    Ok(RleDec { out_cnt: 0, limit })
  }
}

#[derive(Clone, Copy, Debug, Default)]
struct RleEnc;

impl OneShotEncoder for RleEnc {
  fn compress_into(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<(), CompressError> {
    let mut idx = 0;
    while idx < src.len() {
      let byte = src[idx];
      let mut run = 1;
      while idx + run < src.len() && src[idx + run] == byte && run < u16::MAX as usize {
        run += 1;
      }
      dst.push(byte);
      dst.push((run >> 8) as u8);
      dst.push(run as u8);
      idx += run;
    }
    Ok(())
  }
}

impl StreamEncoder for RleEnc {
  fn push(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<(), CompressError> {
    <Self as OneShotEncoder>::compress_into(self, src, dst)
  }

  fn flush(&mut self, _dst: &mut Vec<u8>) -> Result<(), CompressError> {
    Ok(())
  }

  fn finish(&mut self, _dst: &mut Vec<u8>) -> Result<(), CompressError> {
    Ok(())
  }

  fn reset(&mut self) {}
}

struct RleDec {
  out_cnt: usize,
  limit: DecodeLimit,
}

impl StreamDecoder for RleDec {
  fn push(&mut self, src: &[u8], dst: &mut Vec<u8>) -> Result<DecodeStep, CompressError> {
    if src.len() % 3 != 0 {
      return Err(CompressError::CorruptData);
    }
    for run in src.as_chunks::<3>().0 {
      let len = usize::from(u16::from_be_bytes([run[1], run[2]]));
      let out_cnt = self.out_cnt.saturating_add(len);
      if out_cnt > self.limit.max_output_byte {
        return Err(CompressError::OutputLimitExceeded);
      }
      self.out_cnt = out_cnt;
      dst.extend(repeat_n(run[0], len));
    }
    Ok(DecodeStep::NeedInput)
  }

  fn finish(&mut self, _dst: &mut Vec<u8>) -> Result<(), CompressError> {
    Ok(())
  }

  fn reset(&mut self, limit: DecodeLimit) {
    self.out_cnt = 0;
    self.limit = limit;
  }
}

#[test]
fn custom_layer_large_body_chunks_yields_and_round_trips() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
  let exec = Executor::with_driver_clock(Rc::clone(&driver));
  exec.block_on(async move {
    let cfg = CompressCfg::new().with_pref_li(RLE_PREF);
    let plain = vec![b'a'; 256 * 1024];
    let expected = plain.clone();
    let app = Router::new()
      .get("/big", move || {
        let plain = plain.clone();
        async move { Response::from_vec(StatusCode::OK, plain) }
      })
      .layer(CompressLayer::with_stack(
        cfg,
        RLE,
        CodecChain::new(RleCodec, NoCodec),
      ));

    serve_one(&driver, SrvCfg::new(), app, async |addr| {
      let mut client = connect(&driver, addr).await;
      let yielded = Rc::new(Cell::new(false));
      let ticker = spawn_local({
        let yielded = Rc::clone(&yielded);
        async move {
          yield_now().await;
          yielded.set(true);
        }
      });
      client
        .send(b"GET /big HTTP/1.1\r\nHost: x\r\nAccept-Encoding: x-rle\r\n\r\n")
        .await;
      let resp = client.recv_response().await;
      ticker.await.expect("ticker");
      assert!(yielded.get());
      assert_eq!(resp.status, 200);
      assert_eq!(resp.header("content-encoding"), Some("x-rle"));

      let mut dec = RleDec {
        out_cnt: 0,
        limit: DecodeLimit::new(),
      };
      let mut out = Vec::new();
      dec.push(&resp.body, &mut out).expect("decode rle");
      dec.finish(&mut out).expect("finish rle");
      assert_eq!(out, expected);
    })
    .await;
  });
}

#[cfg(feature = "h2")]
mod h2 {
  use core::net::Ipv4Addr;
  use std::{net::SocketAddr, rc::Rc};

  use hio_buf::LocalBuf;
  use hio_compress::{BuiltinCodec, Encoding, OneShotEncoder};
  use hio_exec::{Executor, spawn_local};
  use hio_http_base::vocab::StatusCode;
  use hio_mock::MockDriver;
  use hio_net::NetCore;
  use hio_req::{H2Conn, H2Stream, HeaderRef};
  use hio_srv::{Ctx, Response, Router, Server};
  use hio_tcp::{OwnedReadHalf, OwnedWriteHalf, TcpListener, TcpStream};
  use hio_trait::DriverCfg;

  use super::{decode_with, large_compressible};

  fn encode_with(encoding: Encoding, src: &[u8]) -> Vec<u8> {
    let mut encoder = BuiltinCodec::for_encoding(encoding)
      .expect("built-in codec")
      .one_shot()
      .expect("one-shot encoder");
    let mut out = Vec::new();
    encoder.compress_into(src, &mut out).expect("encode");
    out
  }

  type OwnedConn = (OwnedReadHalf<MockDriver>, OwnedWriteHalf<MockDriver>);

  async fn bind(core: &NetCore<MockDriver>) -> (TcpListener<MockDriver>, SocketAddr) {
    let listener =
      TcpListener::bind(core.clone(), SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).expect("bind");
    let addr = listener.local_addr().expect("listener address");
    (listener, addr)
  }

  async fn h2_conn(core: &NetCore<MockDriver>, addr: SocketAddr) -> Rc<H2Conn<OwnedConn>> {
    let tcp = TcpStream::connect(core.clone(), addr)
      .await
      .expect("h2 connect");
    let (rx, tx) = tcp.into_split();
    Rc::new(H2Conn::new((rx, tx)).expect("h2 client"))
  }

  fn req_head<'a>(method: &'a str, path: &'a str) -> [HeaderRef<'a>; 4] {
    [
      HeaderRef {
        name: ":method",
        val: method,
      },
      HeaderRef {
        name: ":scheme",
        val: "http",
      },
      HeaderRef {
        name: ":path",
        val: path,
      },
      HeaderRef {
        name: ":authority",
        val: "localhost",
      },
    ]
  }

  async fn read_body(stream: &mut H2Stream) -> Vec<u8> {
    let mut out = Vec::new();
    while let Some(chunk) = stream.next_chunk().await.expect("body chunk") {
      out.extend_from_slice(&chunk);
    }
    out
  }

  #[test]
  fn h2_large_compress_and_decompress_offload_without_stalling_streams() {
    let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("driver");
    let exec = Executor::with_driver_clock(Rc::clone(&driver));
    exec.block_on(async move {
      let core = NetCore::new(Rc::clone(&driver));
      let (listener, addr) = bind(&core).await;
      let big_resp = large_compressible(512 * 1024);
      let expected_resp = big_resp.clone();
      let app = Router::new()
        .get("/big", move || {
          let big_resp = big_resp.clone();
          async move {
            Response::from_vec(StatusCode::OK, big_resp).header("content-type", "text/plain")
          }
        })
        .post("/echo", |ctx: Ctx<()>| async move {
          Response::from_vec(StatusCode::OK, ctx.body().to_vec())
        })
        .get("/ping", || async { Response::ok("pong") });
      let _server = spawn_local(async move { Server::with_listener(listener).serve(app).await });

      let conn = h2_conn(&core, addr).await;

      // 1. High-expansion zstd request (< 16 KiB compressed, 256 KiB plaintext).
      let high_ratio_plain = large_compressible(256 * 1024);
      let high_ratio_coded = encode_with(Encoding::Zstd, &high_ratio_plain);
      assert!(high_ratio_coded.len() < 16 * 1024);
      let len_str = high_ratio_coded.len().to_string();
      let mut headers = req_head("POST", "/echo").to_vec();
      headers.push(HeaderRef {
        name: "content-encoding",
        val: "zstd",
      });
      headers.push(HeaderRef {
        name: "content-length",
        val: &len_str,
      });
      let mut stream = conn.start_request(&headers, false).await.expect("echo1");
      stream
        .send_data(LocalBuf::from_vec(high_ratio_coded), true)
        .await
        .expect("send echo1");

      // Concurrent ping on the same HTTP/2 connection.
      let mut ping = conn
        .start_request(&req_head("GET", "/ping"), true)
        .await
        .expect("ping");
      assert_eq!(ping.recv_head().await.expect("ping head").status(), 200);
      assert_eq!(read_body(&mut ping).await, b"pong");

      let head = stream.recv_head().await.expect("echo1 head");
      assert_eq!(head.status(), 200);
      assert_eq!(read_body(&mut stream).await, high_ratio_plain);

      // 2. Large compressed request (> 16 KiB compressed) with pseudo-random bytes.
      let mut noisy = Vec::with_capacity(64 * 1024);
      let mut state = 0x1234_5678_9abc_def0_u64;
      for _ in 0..(64 * 1024) {
        state = state
          .wrapping_mul(6_364_136_223_846_793_005)
          .wrapping_add(1);
        noisy.push((state >> 24) as u8);
      }
      let large_coded = encode_with(Encoding::Zstd, &noisy);
      assert!(large_coded.len() >= 16 * 1024);
      let len_str = large_coded.len().to_string();
      let mut headers = req_head("POST", "/echo").to_vec();
      headers.push(HeaderRef {
        name: "content-encoding",
        val: "zstd",
      });
      headers.push(HeaderRef {
        name: "content-length",
        val: &len_str,
      });
      let mut stream = conn.start_request(&headers, false).await.expect("echo2");
      stream
        .send_data(LocalBuf::from_vec(large_coded), true)
        .await
        .expect("send echo2");
      let head = stream.recv_head().await.expect("echo2 head");
      assert_eq!(head.status(), 200);
      assert_eq!(read_body(&mut stream).await, noisy);

      // 3. Large response compression over HTTP/2.
      let mut headers = req_head("GET", "/big").to_vec();
      headers.push(HeaderRef {
        name: "accept-encoding",
        val: "zstd",
      });
      let mut big_stream = conn.start_request(&headers, true).await.expect("big");
      let big_head = big_stream.recv_head().await.expect("big head");
      assert_eq!(big_head.status(), 200);
      assert_eq!(big_head.header_str("content-encoding"), Some("zstd"));
      let wire = read_body(&mut big_stream).await;
      assert_eq!(decode_with(Encoding::Zstd, &wire), expected_resp);
    });
  }
}
