//! Regression tests for `IF283`: stale-generation `StreamLimit` and RPC `Timeout` reconnects.

use core::{future::Future, pin::Pin, time::Duration};
use std::{
  cell::RefCell,
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerDialer, PeerObjClient, RemoteOnly};
use anydb_spi_obj::{ObjErr, ObjKey, ObjResult, ObjStore, PutCond};
use hio::{JoinHandle, PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{
  DcidRoute, PathTelemetry, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream,
};
use hio_rpc::{NetClass, PathMeta, PlaneMask, RpcConn, RpcErr, RpcResult, RpcStream};

const FOREVER: u32 = u32::MAX;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(2);
const COOLDOWN_MARGIN: Duration = Duration::from_millis(1_100);

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

struct FaultPlan {
  next_gen: u64,
  dial_cnt: u32,
  stream_limit: Vec<u32>,
  timeout: Vec<u32>,
}

impl FaultPlan {
  fn new(stream_limit: Vec<u32>, timeout: Vec<u32>) -> Self {
    Self {
      next_gen: 1,
      dial_cnt: 0,
      stream_limit,
      timeout,
    }
  }

  fn take_failure(list: &mut [u32], gen_id: u64) -> bool {
    let idx = usize::try_from(gen_id.saturating_sub(1)).unwrap_or(usize::MAX);
    let Some(remaining) = list.get_mut(idx) else {
      return false;
    };
    if *remaining == 0 {
      return false;
    }
    if *remaining != FOREVER {
      *remaining -= 1;
    }
    true
  }

  fn set_stream_limit(&mut self, gen_id: u64, remaining: u32) {
    if let Ok(idx) = usize::try_from(gen_id.saturating_sub(1))
      && let Some(slot) = self.stream_limit.get_mut(idx)
    {
      *slot = remaining;
    }
  }
}

#[derive(Clone)]
struct FaultyConn {
  inner: PlainConn<PlatDriver>,
  gen_id: u64,
  plan: Rc<RefCell<FaultPlan>>,
}

struct FaultyStream {
  inner: PlainStream<PlatDriver>,
  fail_timeout: bool,
}

impl RpcStream for FaultyStream {
  fn id(&self) -> u64 {
    RpcStream::id(&self.inner)
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    if self.fail_timeout {
      return Err(RpcErr::Timeout);
    }
    RpcStream::send_pair(&mut self.inner, head, body, finish).await
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    RpcStream::recv_chunk_into(&mut self.inner, dst).await
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    RpcStream::recv_exact(&mut self.inner, len).await
  }

  fn reset(&mut self, code: u64) -> RpcResult<()> {
    RpcStream::reset(&mut self.inner, code)
  }
}

impl RpcConn for FaultyConn {
  type Stream = FaultyStream;

  fn open_bidi(&self) -> RpcResult<FaultyStream> {
    let limit = {
      let mut plan = self.plan.borrow_mut();
      FaultPlan::take_failure(&mut plan.stream_limit, self.gen_id)
    };
    if limit {
      return Err(RpcErr::StreamLimit);
    }
    let fail_timeout = {
      let mut plan = self.plan.borrow_mut();
      FaultPlan::take_failure(&mut plan.timeout, self.gen_id)
    };
    let inner = RpcConn::open_bidi(&self.inner)?;
    Ok(FaultyStream {
      inner,
      fail_timeout,
    })
  }

  fn is_peer_draining(&self) -> bool {
    RpcConn::is_peer_draining(&self.inner)
  }

  fn is_closed(&self) -> bool {
    RpcConn::is_closed(&self.inner)
  }

  fn peer_addr(&self) -> SocketAddr {
    RpcConn::peer_addr(&self.inner)
  }

  fn telemetry(&self) -> PathTelemetry {
    RpcConn::telemetry(&self.inner)
  }
}

struct FaultDialer {
  endpoint: Rc<PlainEndpoint<PlatDriver>>,
  plan: Rc<RefCell<FaultPlan>>,
}

impl PeerDialer<FaultyConn> for FaultDialer {
  fn dial(
    &self,
    addr: SocketAddr,
    _net_class: NetClass,
  ) -> Pin<Box<dyn Future<Output = ObjResult<FaultyConn>> + '_>> {
    let endpoint = Rc::clone(&self.endpoint);
    let plan = Rc::clone(&self.plan);
    Box::pin(async move {
      let inner = endpoint
        .connect(addr)
        .await
        .map_err(|err| ObjErr::Backend(format!("fault peer {addr} dial failed: {err}").into()))?;
      let gen_id = {
        let mut plan = plan.borrow_mut();
        plan.dial_cnt += 1;
        let gen_id = plan.next_gen;
        plan.next_gen += 1;
        gen_id
      };
      Ok(FaultyConn {
        inner,
        gen_id,
        plan,
      })
    })
  }
}

struct Fixture {
  client: PeerObjClient<PlatDriver, RemoteOnly, FaultyConn>,
  plan: Rc<RefCell<FaultPlan>>,
  task: JoinHandle<()>,
}

impl Fixture {
  fn new(route: u8, stream_limit: Vec<u32>, timeout: Vec<u32>) -> Result<Self, Box<dyn Error>> {
    let srv_ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
    )?;
    let addr = srv_ep.local_addr()?;
    let srv = ObjRpcServer::new(srv_ep, MemObjStore::new());
    let task = spawn_local(async move {
      let _ = srv.serve().await;
    });

    let cli_ep = Rc::new(PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, route + 1)).with_mode(PlainMode::Crc32c),
    )?);
    let plan = Rc::new(RefCell::new(FaultPlan::new(stream_limit, timeout)));
    let dialer: Rc<dyn PeerDialer<FaultyConn>> = Rc::new(FaultDialer {
      endpoint: cli_ep,
      plan: Rc::clone(&plan),
    });
    let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
    let peer_conn: ObjPeerConn<PlatDriver, FaultyConn> =
      ObjPeerConn::with_dialer_paths(dialer, vec![meta])?;
    let peer_conn = Rc::new(peer_conn);
    let client: PeerObjClient<PlatDriver, RemoteOnly, FaultyConn> =
      PeerObjClient::remote_conn_pool_reconnect(peer_conn, CLIENT_TIMEOUT);
    Ok(Self { client, plan, task })
  }
}

impl Drop for Fixture {
  fn drop(&mut self) {
    self.task.cancel();
  }
}

#[hio::test]
async fn consecutive_stream_limits_evict_and_success_resets_streak() -> Result<(), Box<dyn Error>> {
  let fixture = Fixture::new(12, vec![FOREVER, 0, 0], vec![0, 0, 0])?;
  let key = ObjKey::parse("if283/stream-limit")?;

  let first = fixture.client.put(&key, b"one", PutCond::overwrite()).await;
  assert!(matches!(first, Err(ObjErr::Backend(_))));
  assert_eq!(fixture.plan.borrow().dial_cnt, 1);
  assert_eq!(fixture.client.remote_rpc_cnt(), 1);

  // The second consecutive StreamLimit on the same generation evicts it and retries on gen 2.
  let meta = fixture
    .client
    .put(&key, b"two", PutCond::overwrite())
    .await?;
  assert_eq!(meta.size_byte, 3);
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);
  assert_eq!(fixture.client.remote_rpc_cnt(), 3);

  sleep(COOLDOWN_MARGIN).await;

  // A single StreamLimit after a success must not evict until a second one arrives.
  fixture.plan.borrow_mut().set_stream_limit(2, 1);
  let single = fixture.client.head(&key).await;
  assert!(matches!(single, Err(ObjErr::Backend(_))));
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);

  assert_eq!(fixture.client.get(&key).await?.data, b"two");

  fixture.plan.borrow_mut().set_stream_limit(2, 1);
  let isolated = fixture.client.head(&key).await;
  assert!(matches!(isolated, Err(ObjErr::Backend(_))));
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);
  assert_eq!(fixture.client.remote_rpc_cnt(), 6);
  Ok(())
}

#[hio::test]
async fn rpc_timeout_invalidates_and_reconnects() -> Result<(), Box<dyn Error>> {
  let fixture = Fixture::new(14, vec![0, 0, 0], vec![FOREVER, 0, 0])?;
  let key = ObjKey::parse("if283/timeout")?;

  let meta = fixture
    .client
    .put(&key, b"timeout-ok", PutCond::overwrite())
    .await?;
  assert_eq!(meta.size_byte, 10);
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);
  assert_eq!(fixture.client.remote_rpc_cnt(), 2);
  assert_eq!(fixture.client.get(&key).await?.data, b"timeout-ok");
  Ok(())
}

#[hio::test]
async fn stream_limit_cooldown_prevents_reconnect_storm() -> Result<(), Box<dyn Error>> {
  let fixture = Fixture::new(16, vec![2, 0, 0], vec![0, 0, 0])?;
  let key = ObjKey::parse("if283/cooldown")?;

  assert!(matches!(
    fixture.client.head(&key).await,
    Err(ObjErr::Backend(_))
  ));
  assert_eq!(fixture.plan.borrow().dial_cnt, 1);

  let meta = fixture
    .client
    .put(&key, b"ok", PutCond::overwrite())
    .await?;
  assert_eq!(meta.size_byte, 2);
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);

  fixture.plan.borrow_mut().set_stream_limit(2, FOREVER);
  for _ in 0..3 {
    let res = fixture.client.head(&key).await;
    assert!(matches!(res, Err(ObjErr::Backend(_))));
  }
  assert_eq!(fixture.plan.borrow().dial_cnt, 2);
  assert_eq!(fixture.client.remote_rpc_cnt(), 6);
  Ok(())
}
