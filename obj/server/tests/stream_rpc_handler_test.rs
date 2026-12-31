//! Unit tests verifying `ObjRpcHandler` `StreamRpcHandler<St>` and generic `C: RpcConn` clients.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::{Future, poll_fn},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::Pin,
  rc::Rc,
  task::{Poll, Waker},
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  BulkClient, ObjPeerConn, ObjRpcHandler, PeerDialer, PeerObjClient, RemoteOnly,
};
use anydb_spi_obj::{
  DeleteCond, ObjKey, ObjResult, ObjStore, ObjStreamStore, PutCond, StreamGetReq, StreamPutInit,
};
use hio::{PlatDriver, spawn_local, time::try_now_ns};
use hio_quic_plain::{PathTelemetry, PlainConn};
use hio_rpc::{
  AbortSource, CallCtx, MultiPathRpcClient, NetClass, PathMeta, PlaneMask, RpcConn, RpcErr,
  RpcResult, RpcStream, StreamRpcHandler, read_rpc_frame,
};

/// Reads the executor nanosecond clock for wire timeout conversion.
fn now_ns() -> u64 {
  try_now_ns().unwrap_or_default()
}

#[derive(Default)]
struct HalfPipe {
  buf: VecDeque<u8>,
  fin: bool,
  reset_code: Option<u64>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct PipeInner {
  a_to_b: RefCell<HalfPipe>,
  b_to_a: RefCell<HalfPipe>,
}

struct PipeStream {
  id: u64,
  is_a: bool,
  inner: Rc<PipeInner>,
}

impl PipeStream {
  fn pair(id: u64) -> (Self, Self) {
    let inner = Rc::new(PipeInner::default());
    (
      Self {
        id,
        is_a: true,
        inner: Rc::clone(&inner),
      },
      Self {
        id,
        is_a: false,
        inner,
      },
    )
  }

  fn send_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.a_to_b
    } else {
      &self.inner.b_to_a
    }
  }

  fn recv_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.b_to_a
    } else {
      &self.inner.a_to_b
    }
  }
}

impl RpcStream for PipeStream {
  fn id(&self) -> u64 {
    self.id
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    if half.reset_code.is_some() {
      return Err(RpcErr::Canceled);
    }
    half.buf.extend(head);
    half.buf.extend(body);
    if finish {
      half.fin = true;
    }
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    poll_fn(|cx| {
      let mut half = self.recv_half().borrow_mut();
      if !half.buf.is_empty() {
        let mut n = 0;
        while n < dst.len() {
          if let Some(b) = half.buf.pop_front() {
            dst[n] = b;
            n += 1;
          } else {
            break;
          }
        }
        return Poll::Ready(Ok(n));
      }
      if half.reset_code.is_some() {
        return Poll::Ready(Err(RpcErr::Canceled));
      }
      if half.fin {
        return Poll::Ready(Ok(0));
      }
      half.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut out = vec![0_u8; len];
    let mut off = 0;
    while off < len {
      let n = self.recv_chunk_into(&mut out[off..]).await?;
      if n == 0 {
        return Err(RpcErr::Closed);
      }
      off += n;
    }
    Ok(out)
  }

  fn reset(&mut self, code: u64) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    half.reset_code = Some(code);
    half.fin = true;
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }
}

struct PipeConn<H> {
  addr: SocketAddr,
  handler: H,
  closed: Rc<Cell<bool>>,
  next_id: Rc<Cell<u64>>,
}

impl<H: Clone> Clone for PipeConn<H> {
  fn clone(&self) -> Self {
    Self {
      addr: self.addr,
      handler: self.handler.clone(),
      closed: Rc::clone(&self.closed),
      next_id: Rc::clone(&self.next_id),
    }
  }
}

impl<H: StreamRpcHandler<PipeStream> + Clone + 'static> PipeConn<H> {
  fn new(addr: SocketAddr, handler: H) -> Self {
    Self {
      addr,
      handler,
      closed: Rc::new(Cell::new(false)),
      next_id: Rc::new(Cell::new(1)),
    }
  }
}

impl<H: StreamRpcHandler<PipeStream> + Clone + 'static> RpcConn for PipeConn<H> {
  type Stream = PipeStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if self.closed.get() {
      return Err(RpcErr::Closed);
    }
    let id = self.next_id.get();
    self.next_id.set(id.saturating_add(1));
    let (client_stream, mut server_stream) = PipeStream::pair(id);
    let handler = self.handler.clone();
    drop(spawn_local(async move {
      if let Ok(Some(first)) = read_rpc_frame(&mut server_stream).await {
        let deadline = first
          .timeout_ms
          .map(|ms| now_ns().saturating_add(ms.saturating_mul(1_000_000)));
        let abort = AbortSource::new();
        let ctx = CallCtx::new_ns(deadline, abort.token(), first.idem_key);
        let _ = handler.handle(ctx, first, server_stream).await;
      }
    }));
    Ok(client_stream)
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    self.closed.get()
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    PathTelemetry::default()
  }
}

struct PipeDialer<H> {
  handler: H,
  dialed: Rc<RefCell<Vec<(SocketAddr, NetClass)>>>,
}

impl<H: StreamRpcHandler<PipeStream> + Clone + 'static> PeerDialer<PipeConn<H>> for PipeDialer<H> {
  fn dial(
    &self,
    addr: SocketAddr,
    net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<PipeConn<H>>> + '_>> {
    self.dialed.borrow_mut().push((addr, net_class));
    let handler = self.handler.clone();
    Box::pin(async move { Ok(PipeConn::new(addr, handler)) })
  }
}

fn pipe_addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

#[test]
fn plain_default_type_params_compile() {
  fn _accept_defaults(
    _bulk: Option<BulkClient<PlainConn<PlatDriver>>>,
    _peer: Option<ObjPeerConn<PlatDriver>>,
    _client: Option<PeerObjClient<PlatDriver>>,
  ) {
  }
}

#[hio::test]
async fn stream_rpc_handler_executes_unary_and_streaming_over_pipe_conn() {
  let store = MemObjStore::new();
  let handler = ObjRpcHandler::new(store);
  let addr = pipe_addr(19001);
  let conn = PipeConn::new(addr, handler.clone());

  let mp = Rc::new(MultiPathRpcClient::with_default());
  let meta = PathMeta::new(addr)
    .with_net_class(NetClass::Public)
    .with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone()).unwrap();

  let client: PeerObjClient<PlatDriver, RemoteOnly, PipeConn<ObjRpcHandler<MemObjStore>>> =
    PeerObjClient::remote_conn_multipath(mp, vec![(addr, conn)], Duration::from_secs(2)).unwrap();

  let key = ObjKey::parse("m1/stream-rpc/unary").unwrap();
  let put_meta = client
    .put(&key, b"hello-stream-handler", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(put_meta.size_byte, 20);
  assert_eq!(
    client.get(&key).await.unwrap().data,
    b"hello-stream-handler"
  );
  assert_eq!(client.head(&key).await.unwrap().size_byte, 20);
  assert!(client.delete(&key, DeleteCond::any()).await.unwrap());

  let dialed = Rc::new(RefCell::new(Vec::new()));
  let dialer: Rc<dyn PeerDialer<PipeConn<ObjRpcHandler<MemObjStore>>>> = Rc::new(PipeDialer {
    handler,
    dialed: Rc::clone(&dialed),
  });
  let peer_conn =
    Rc::new(ObjPeerConn::<PlatDriver, _>::with_dialer_paths(dialer, vec![meta]).unwrap());
  let stream_client: PeerObjClient<PlatDriver, RemoteOnly, PipeConn<ObjRpcHandler<MemObjStore>>> =
    PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));

  let stream_key = ObjKey::parse("m1/stream-rpc/stream").unwrap();
  let chunks = [vec![0x11_u8; 512], vec![0x22_u8; 300]];
  let mut idx = 0_usize;
  let stream_meta = stream_client
    .put_stream(
      StreamPutInit::new(stream_key.clone(), PutCond::if_absent()),
      || {
        let next = chunks.get(idx).cloned();
        idx += 1;
        async move { Ok(next) }
      },
    )
    .await
    .unwrap();
  assert_eq!(stream_meta.size_byte, 812);
  assert_eq!(*dialed.borrow(), vec![(addr, NetClass::Public)]);

  let got = Rc::new(RefCell::new(Vec::new()));
  let sink = Rc::clone(&got);
  let total = stream_client
    .get_stream(
      StreamGetReq {
        key: stream_key,
        range: None,
        chunk_byte: 256,
        max_inflight: 4,
      },
      |chunk| {
        sink.borrow_mut().extend_from_slice(&chunk);
        async { Ok(()) }
      },
    )
    .await
    .unwrap();
  assert_eq!(total, 812);
  let mut expected = vec![0x11_u8; 512];
  expected.extend_from_slice(&[0x22_u8; 300]);
  assert_eq!(*got.borrow(), expected);
  assert_eq!(peer_conn.bulk_path_count(), 1);
}
