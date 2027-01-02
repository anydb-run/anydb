//! Regression tests for `B5b2`: cancel-safe `IncrementalFrameReader` and `RpcSetServer::shutdown`.

use std::{rc::Rc, time::Duration};

use hio_exec::{Either, Executor, select, spawn_local, timeout, yield_now};
#[cfg(target_os = "linux")]
use hio_linux::LinuxDriver as PlatDriver;
#[cfg(target_os = "macos")]
use hio_mac::MacDriver as PlatDriver;
use hio_rpc::{IncrementalFrameReader, MsgKind, RpcErr, RpcFrame, RpcResult, RpcStream};
use hio_sync::Notify;
use hio_trait::DriverCfg;
#[cfg(target_os = "windows")]
use hio_win::WinDriver as PlatDriver;

struct TrickleStream {
  wire: Vec<u8>,
  pos: usize,
  step: usize,
  yield_every_read: bool,
}

impl TrickleStream {
  fn new(wire: Vec<u8>, step: usize, yield_every_read: bool) -> Self {
    Self {
      wire,
      pos: 0,
      step: step.max(1),
      yield_every_read,
    }
  }
}

impl RpcStream for TrickleStream {
  fn id(&self) -> u64 {
    1
  }

  async fn send_pair(&mut self, _head: &[u8], _body: &[u8], _finish: bool) -> RpcResult<()> {
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if self.yield_every_read {
      yield_now().await;
    }
    if dst.is_empty() || self.pos >= self.wire.len() {
      return Ok(0);
    }
    let avail = self.wire.len() - self.pos;
    let take = avail.min(dst.len()).min(self.step);
    dst[..take].copy_from_slice(&self.wire[self.pos..self.pos + take]);
    self.pos += take;
    Ok(take)
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut buf = vec![0_u8; len];
    self.recv_exact_into(&mut buf).await?;
    Ok(buf)
  }
}

#[test]
fn incremental_frame_reader_is_cancel_safe_and_enforces_limits() {
  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("driver");
  Executor::new(driver).block_on(Box::pin(async {
    let f1 = RpcFrame::new(MsgKind::StreamItem, 11, 22, b"alpha-payload".to_vec())
      .with_timeout_ms(Some(500))
      .with_hlc_ms(Some(1_700_000_000_000))
      .with_idem_key(Some(0xDEAD_BEEF_CAFE_BABE));
    let f2 = RpcFrame::new(MsgKind::Cancel, 11, 22, Vec::new());

    let mut wire = f1.encode().expect("encode f1");
    wire.extend_from_slice(&f2.encode().expect("encode f2"));

    let mut stream = TrickleStream::new(wire, 2, true);
    let mut reader = IncrementalFrameReader::new();
    let tick = Rc::new(Notify::new());
    let tick_tx = Rc::clone(&tick);
    let ticker = spawn_local(async move {
      for _ in 0..200 {
        tick_tx.notify_one();
        yield_now().await;
      }
    });

    // Repeatedly cancel `next_frame` via `select` across fixed head, optional
    // metadata slots, and payload reads; zero bytes may be lost.
    let mut cancel_cnt = 0_usize;
    let decoded_1 = loop {
      match select(reader.next_frame(&mut stream), tick.notified()).await {
        Either::Left(res) => break res.expect("decode f1").expect("some f1"),
        Either::Right(()) => cancel_cnt += 1,
      }
    };
    assert!(cancel_cnt > 0, "select must actually preempt next_frame");
    assert_eq!(decoded_1, f1);

    let decoded_2 = reader
      .next_frame(&mut stream)
      .await
      .expect("decode f2")
      .expect("some f2");
    assert_eq!(decoded_2, f2);

    let eof = reader.next_frame(&mut stream).await.expect("clean eof");
    assert!(eof.is_none());
    ticker.cancel();
    drop(ticker);

    // Payload limit rejection.
    let big = RpcFrame::new(MsgKind::UnaryReq, 1, 1, vec![7_u8; 64]);
    let mut lim_stream = TrickleStream::new(big.encode().expect("encode big"), 5, false);
    let mut lim_reader = IncrementalFrameReader::new();
    let err = lim_reader
      .next_frame_limited(&mut lim_stream, 32)
      .await
      .expect_err("payload over limit must fail");
    assert!(matches!(err, RpcErr::Codec(_)));

    // Truncated mid-frame stream must report RpcErr::Closed instead of Ok(None).
    let full = f1.encode().expect("encode f1");
    let mut trunc_stream = TrickleStream::new(full[..full.len() - 3].to_vec(), 3, false);
    let mut trunc_reader = IncrementalFrameReader::new();
    let trunc_err = trunc_reader
      .next_frame(&mut trunc_stream)
      .await
      .expect_err("mid-frame EOF must error");
    assert!(matches!(trunc_err, RpcErr::Closed));
  }));
}

#[cfg(feature = "quic-plain")]
#[test]
fn rpc_set_server_shutdown_closes_sockets_and_unblocks_serve() {
  use std::net::{IpAddr, Ipv4Addr, SocketAddr};

  use hio_net::NetCore;
  use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpointSet, PlainMode, PlainStream};
  use hio_rpc::{CallCtx, RpcHandler, RpcSetServer};
  use hio_trait::UdpDriver;

  #[derive(Clone)]
  struct NoopHandler;

  impl<D: UdpDriver + 'static> RpcHandler<D> for NoopHandler {
    async fn handle(
      &self,
      _ctx: CallCtx,
      _first: RpcFrame,
      _stream: PlainStream<D>,
    ) -> RpcResult<()> {
      Ok(())
    }
  }

  let (driver, _wake) = PlatDriver::new(&DriverCfg::new()).expect("driver");
  let net = NetCore::new(Rc::clone(&driver));
  Executor::new(driver).block_on(Box::pin(async move {
    let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let set = PlainEndpointSet::bind_all(
      net,
      &[loopback, loopback],
      PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
    )
    .expect("bind set");
    let srv = Rc::new(RpcSetServer::new(set));
    assert_eq!(srv.local_addr_li().expect("addrs").len(), 2);

    let srv_run = Rc::clone(&srv);
    let serve_task = spawn_local(async move { srv_run.serve(NoopHandler).await });
    yield_now().await;

    timeout(Duration::from_secs(2), srv.shutdown())
      .await
      .expect("shutdown completes quickly");
    let res = timeout(Duration::from_secs(2), serve_task)
      .await
      .expect("serve unblocks on shutdown");
    assert!(
      res.is_ok(),
      "unexpected serve result after shutdown: {res:?}"
    );
  }));
}
