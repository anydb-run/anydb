//! HTTP request-capture helpers for PD API v2 tests.

use std::{
  cell::{Cell, RefCell},
  net::Ipv4Addr,
  rc::Rc,
};

use anydb_grpc::{GrpcChannel, H2Cfg};
use anydb_kv::{KvError, PdClient};
use hio::{
  IoError, IoResult, JoinHandle,
  buf::{AsyncReadRent, LocalBuf, WriteRentExt},
  chan::oneshot,
  tcp::listen,
  time::sleep,
};

use super::{H2Server, HttpReply, read_http_head};

/// Reads one HTTP/1.1 request head from a scripted test peer.
pub async fn read_request_head(stream: &mut impl AsyncReadRent) -> IoResult<Vec<u8>> {
  read_http_head(stream).await
}

/// Starts a minimal gRPC peer and captures the raw HTTP request head.
pub async fn pd_with_http_capture(
  reply: HttpReply,
) -> Result<
  (
    PdClient,
    Rc<RefCell<Vec<u8>>>,
    Rc<Cell<u32>>,
    oneshot::OneshotTx<()>,
    Vec<JoinHandle<IoResult<()>>>,
  ),
  KvError,
> {
  let grpc_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("grpc listen failed"))?;
  let grpc_addr = grpc_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("grpc address unavailable"))?;
  let http_listener =
    listen((Ipv4Addr::LOCALHOST, 0)).map_err(|_| KvError::RegionError("http listen failed"))?;
  let http_addr = http_listener
    .local_addr()
    .map_err(|_| KvError::RegionError("http address unavailable"))?;
  let (stop, stopped) = oneshot::channel::<()>();
  let grpc = hio::try_spawn_local(async move {
    let (stream, _) = grpc_listener.accept().await?;
    let (rx, tx) = stream.into_split();
    let mut srv = H2Server::new(rx, tx);
    srv.handshake().await?;
    let _ = stopped.await;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("grpc peer spawn failed"))?;
  let request_cnt = Rc::new(Cell::new(0_u32));
  let server_cnt = Rc::clone(&request_cnt);
  let captured = Rc::new(RefCell::new(Vec::new()));
  let captured_head = Rc::clone(&captured);
  let http = hio::try_spawn_local(async move {
    let (mut stream, _) = http_listener.accept().await?;
    let head = read_http_head(&mut stream).await?;
    captured_head.borrow_mut().extend_from_slice(&head);
    server_cnt.set(server_cnt.get().saturating_add(1));
    if !reply.delay.is_zero() {
      sleep(reply.delay).await;
    }
    let head = format!(
      "HTTP/1.1 {} test\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
      reply.status, reply.declared_len
    );
    let mut out = head.into_bytes();
    out.extend_from_slice(&reply.body[..reply.send_len]);
    stream
      .write_all(LocalBuf::copy_from_slice(&out))
      .await
      .0?;
    Ok::<(), IoError>(())
  })
  .map_err(|_| KvError::RegionError("http peer spawn failed"))?;
  let channel = GrpcChannel::connect("127.0.0.1", grpc_addr.port(), H2Cfg::default())
    .await
    .map_err(|_| KvError::RegionError("grpc connect failed"))?;
  let pd = PdClient::with_channel(channel, 9, format!("http://{http_addr}"));
  Ok((pd, captured, request_cnt, stop, vec![grpc, http]))
}
