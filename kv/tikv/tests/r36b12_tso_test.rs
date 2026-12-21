//! r36b12: TSO mesh zero-wait pipeline, endpoint rediscovery and keyspace binding.

pub mod support;

use std::{
  cell::Cell,
  error,
  net::Ipv4Addr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_kv::{KvResult, PdClient, TiKvTransport, TsoAlloc, TsoSource};
use anydb_kv_proto::{pdpb, tsopb};
use hio::{
  IoError, IoResult, Runtime,
  buf::{LocalBuf, WriteRentExt},
  chan::oneshot,
  sync::{AbortSource, Notify},
  tcp::{TcpListener, listen},
  try_spawn_local,
};
use hio_trait::ErrorKind;
use prost::Message;
use support::{H2Server, finish_http, http::read_request_head, send_unary};

type TestResult = Result<(), Box<dyn error::Error>>;

struct ReadyTso {
  next: Cell<u64>,
}

impl TsoSource for ReadyTso {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let next = self.next.get().saturating_add(u64::from(count));
    self.next.set(next);
    Ok(TsoAlloc {
      physical: 100,
      logical_end: next,
      suffix_bit: 0,
    })
  }
}

struct GateState {
  active: Cell<u32>,
  max_active: Cell<u32>,
  started: Cell<u32>,
  next: Cell<u64>,
  started_notify: Notify,
  release_notify: Notify,
}

#[derive(Clone)]
struct GatedTso {
  state: Rc<GateState>,
}

impl TsoSource for GatedTso {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let state = &self.state;
    let active = state.active.get().saturating_add(1);
    state.active.set(active);
    if active > state.max_active.get() {
      state.max_active.set(active);
    }
    state.started.set(state.started.get().saturating_add(1));
    state.started_notify.notify_one();
    state.release_notify.notified().await;
    state.active.set(state.active.get().saturating_sub(1));
    let next = state.next.get().saturating_add(u64::from(count));
    state.next.set(next);
    Ok(TsoAlloc {
      physical: 100,
      logical_end: next,
      suffix_bit: 0,
    })
  }
}

async fn wait_started(state: &GateState, target: u32) {
  while state.started.get() < target {
    state.started_notify.notified().await;
  }
}

fn find_group_resp(port: u16, keyspace_id: u32, group_id: u32) -> tsopb::FindGroupByKeyspaceIDResponse {
  tsopb::FindGroupByKeyspaceIDResponse {
    header: Some(tsopb::ResponseHeader {
      cluster_id: 9,
      error: None,
      keyspace_id: Some(keyspace_id),
      keyspace_group_id: group_id,
    }),
    keyspace_group: Some(tsopb::KeyspaceGroup {
      id: group_id,
      user_kind: String::new(),
      split_state: None,
      member_li: vec![tsopb::KeyspaceGroupMember {
        address: format!("127.0.0.1:{port}"),
        is_primary: true,
      }],
    }),
    mod_revision: 1,
  }
}

fn decode_err() -> IoError {
  IoError::new(ErrorKind::InvalidData)
}

async fn serve_tso_ports(listener: TcpListener, port_li: Vec<u16>) -> IoResult<()> {
  for port in port_li {
    let (mut stream, _) = listener.accept().await?;
    let _head = read_request_head(&mut stream).await?;
    let body = format!("[{{\"service-addr\":\"127.0.0.1:{port}\"}}]");
    let reply = format!(
      "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
      body.len()
    );
    stream
      .write_all(LocalBuf::copy_from_slice(reply.as_bytes()))
      .await
      .0?;
  }
  Ok(())
}

async fn serve_find_group(
  listener: TcpListener,
  port: u16,
  group_id: u32,
  seen_keyspace: Rc<Cell<Option<u32>>>,
  stop_rx: oneshot::OneshotRx<()>,
) -> IoResult<()> {
  let (stream, _) = listener.accept().await?;
  let (rx, tx) = stream.into_split();
  let mut srv = H2Server::new(rx, tx);
  srv.handshake().await?;
  let (id, raw) = srv.next_grpc_msg().await?;
  let req = tsopb::FindGroupByKeyspaceIDRequest::decode(raw.as_slice()).map_err(|_| decode_err())?;
  seen_keyspace.set(req.keyspace_id);
  send_unary(&mut srv, id, &find_group_resp(port, req.keyspace_id.unwrap_or(0), group_id)).await?;
  let _ = stop_rx.await;
  Ok(())
}

async fn serve_keyspace_tso(
  listener: TcpListener,
  port: u16,
  keyspace_id: u32,
  group_id: u32,
) -> IoResult<()> {
  let (stream, _) = listener.accept().await?;
  let (rx, tx) = stream.into_split();
  let mut srv = H2Server::new(rx, tx);
  srv.handshake().await?;
  let (find_id, raw) = srv.next_grpc_msg().await?;
  let find = tsopb::FindGroupByKeyspaceIDRequest::decode(raw.as_slice()).map_err(|_| decode_err())?;
  assert_eq!(find.keyspace_id, Some(keyspace_id));
  send_unary(&mut srv, find_id, &find_group_resp(port, keyspace_id, group_id)).await?;
  let (stream_id, raw) = srv.next_grpc_msg().await?;
  let req = tsopb::TsoRequest::decode(raw.as_slice()).map_err(|_| decode_err())?;
  let header = req.header.as_ref().ok_or_else(decode_err)?;
  assert_eq!(header.keyspace_id, Some(keyspace_id));
  assert_eq!(header.keyspace_group_id, group_id);
  let resp = tsopb::TsoResponse {
    header: Some(tsopb::ResponseHeader {
      cluster_id: 9,
      error: None,
      keyspace_id: Some(keyspace_id),
      keyspace_group_id: group_id,
    }),
    count: req.count,
    timestamp: Some(pdpb::Timestamp {
      physical: 100,
      logical: 100 + i64::from(req.count),
      suffix_bit: 0,
    }),
  };
  srv.send_head(stream_id, false).await?;
  srv.send_msg(stream_id, &resp).await
}

#[test]
fn tso_mesh_idle_request_skips_fixed_coalesce_wait() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let (service, mut sources) =
      TiKvTransport::build_tso_mesh_for_test(4, 16, Duration::from_millis(200))?;
    let source = sources.remove(0);
    let abort = AbortSource::new();
    let service_task = try_spawn_local(service.run(
      ReadyTso {
        next: Cell::new(0),
      },
      abort.token(),
    ))
    .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let started = Instant::now();
    let mut rx = source.enqueue(1).await?;
    let alloc = (&mut rx)
      .await
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    assert_eq!(alloc.logical_end, 1);
    assert!(
      started.elapsed() < Duration::from_millis(50),
      "idle TSO waited on the old 200us coalesce window: {:?}",
      started.elapsed()
    );
    abort.abort();
    service_task.cancel();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tso_mesh_pipelines_up_to_inflight_depth() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let state = Rc::new(GateState {
      active: Cell::new(0),
      max_active: Cell::new(0),
      started: Cell::new(0),
      next: Cell::new(0),
      started_notify: Notify::new(),
      release_notify: Notify::new(),
    });
    let (service, mut sources) =
      TiKvTransport::build_tso_mesh_for_test(2, 16, Duration::ZERO)?;
    let source_a = sources.remove(0);
    let source_b = sources.remove(0);
    let abort = AbortSource::new();
    let service_task = try_spawn_local(service.run(
      GatedTso {
        state: Rc::clone(&state),
      },
      abort.token(),
    ))
    .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let mut first = source_a.enqueue(1).await?;
    wait_started(&state, 1).await;
    let mut second = source_b.enqueue(2).await?;
    wait_started(&state, 2).await;
    assert_eq!(
      state.max_active.get(),
      2,
      "two source batches must be in flight while the first is pending"
    );
    state.release_notify.notify_one();
    state.release_notify.notify_one();
    let first = (&mut first)
      .await
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    let second = (&mut second)
      .await
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    assert!(first.logical_end >= 1);
    assert!(second.logical_end >= 1);
    assert_eq!(state.next.get(), 3);
    abort.abort();
    service_task.cancel();
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn refresh_tso_primary_rediscovers_rescheduled_pod() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let old_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let old_port = old_listener.local_addr()?.port();
    let new_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let new_port = new_listener.local_addr()?.port();
    let seen_old = Rc::new(Cell::new(None));
    let seen_new = Rc::new(Cell::new(None));
    let (old_stop, old_stop_rx) = oneshot::channel::<()>();
    let (new_stop, new_stop_rx) = oneshot::channel::<()>();
    let old_task = try_spawn_local(serve_find_group(
      old_listener,
      old_port,
      3,
      Rc::clone(&seen_old),
      old_stop_rx,
    ))
    .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let new_task = try_spawn_local(serve_find_group(
      new_listener,
      new_port,
      4,
      Rc::clone(&seen_new),
      new_stop_rx,
    ))
    .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let http_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let http_port = http_listener.local_addr()?.port();
    let http_task = try_spawn_local(serve_tso_ports(
      http_listener,
      vec![old_port, new_port],
    ))
    .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let (channel, stop, base_task) = support::bootstrap_channel().await?;
    let pd = PdClient::with_channel(channel, 9, format!("http://127.0.0.1:{http_port}"));
    pd.set_keyspace_id(7);
    if let Err(err) = pd.refresh_tso_primary().await {
      return Err(format!("first refresh failed: {err}").into());
    }
    let _ = old_stop.send(());
    old_task.await.map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    if let Err(err) = pd.refresh_tso_primary().await {
      return Err(format!("second refresh failed: {err}").into());
    }
    let _ = new_stop.send(());
    new_task.await.map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    http_task.await.map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    assert_eq!(seen_old.get(), Some(7));
    assert_eq!(seen_new.get(), Some(7));
    finish_http(stop, vec![base_task]).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn tso_request_uses_bound_keyspace_and_group() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let tso_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let tso_port = tso_listener.local_addr()?.port();
    let tso_task = try_spawn_local(serve_keyspace_tso(tso_listener, tso_port, 42, 17))
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let http_listener = listen((Ipv4Addr::LOCALHOST, 0))?;
    let http_port = http_listener.local_addr()?.port();
    let http_task = try_spawn_local(serve_tso_ports(http_listener, vec![tso_port]))
      .map_err(|_| IoError::new(ErrorKind::BrokenPipe))?;
    let (channel, stop, base_task) = support::bootstrap_channel().await?;
    let pd = Rc::new(
      PdClient::with_router_pool_for_test(
        channel,
        9,
        format!("http://127.0.0.1:{http_port}"),
        Vec::new(),
      )
      .await?,
    );
    pd.set_keyspace_id(42);
    pd.refresh_tso_primary().await?;
    let alloc = pd.tso_batch(3).await?;
    assert_eq!(alloc.logical_end, 103);
    tso_task.await.map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    http_task.await.map_err(|_| IoError::new(ErrorKind::BrokenPipe))??;
    finish_http(stop, vec![base_task]).await?;
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
