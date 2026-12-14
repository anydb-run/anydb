//! Storage-rollback replay over the loopback transport.
//!
//! One absorbed `GET` run whose storage round trip fails must stage no reply
//! and hand the whole run back to the caller. The caller must then replay
//! every frame through the dispatcher, so each frame answers exactly once in
//! wire order — including the leading frame, which a rollback replay that
//! popped it aside used to drop from a multi-frame run.
//!
//! Two trigger surfaces are reachable through the wire: a failed `mget` of
//! the absorbed run and a failed `ensure_db` map resolution before the run
//! opens a store. An `open` failure stays unreachable through a logged-in
//! session, because the store constructor rejects only the zero tenant and
//! the batcher never claims that tenant.

mod support;

use std::{
  cell::Cell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, AuthCredential, KeyspaceId, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_tenant::TiKvTenantStore;
use anydb_valkey_proto::{Error as RespError, RespDecoder};
use anydb_valkey_server::{ValkeyAuth, ValkeyAuthPlane, ValkeyServer, ValkeyTenantStore};
use anydb_valkey_store::ValkeyKeyspace;
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::timeout,
};
use support::snapshot::{DEFAULT_USER, TENANT, snapshot};

/// Reply deadline of one frame read, so a broken reply stream fails the test
/// instead of parking it forever.
const REPLY_WAIT: Duration = Duration::from_secs(10);

/// Cluster node identifier of the fixture plane.
const FIXTURE_NODE_ID: u32 = 1;
/// Worker core identifier of the fixture plane.
const FIXTURE_CORE_ID: u32 = 0;

/// One armed read fault of a shared client state.
struct FaultState {
  /// Fault the next matching `get` consumes, or `None` while passing.
  get_fault: Cell<Option<GetFault>>,
}

/// Shape of the read the armed fault rejects.
#[derive(Clone, Copy)]
enum GetFault {
  /// The next `get` fails regardless of shape.
  Any,
  /// Only a multi-row `get` fails, so a single-row point read passes.
  MultiRow,
}

impl FaultState {
  /// Arms one fault for the next matching read.
  fn arm(&self, fault: GetFault) {
    self.get_fault.set(Some(fault));
  }
}

/// Key-value client that forwards every call to the simulator and consumes
/// one armed read fault on the way.
#[derive(Clone)]
struct FaultClient {
  inner: MockTiKvClient,
  state: Rc<FaultState>,
}

impl FaultClient {
  /// Wraps one simulator client with a fresh fault state.
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      state: Rc::new(FaultState {
        get_fault: Cell::new(None),
      }),
    }
  }

  /// Shared fault state, kept by the test to arm faults on the live client.
  fn state(&self) -> Rc<FaultState> {
    Rc::clone(&self.state)
  }
}

impl KvIdentity for FaultClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for FaultClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for FaultClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    let pass = match self.state.get_fault.get() {
      None => true,
      Some(GetFault::MultiRow) if req.key_li.len() < 2 => true,
      Some(_) => false,
    };
    if pass {
      return self.inner.get(req).await;
    }
    self.state.get_fault.set(None);
    Err(KvError::Coprocessor("injected storage read failure"))
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
}

/// Builds the fixture login plane over a transparent fault client.
fn auth_default_nopass() -> ValkeyAuthPlane<FaultClient> {
  let auth = ValkeyAuth::with_tikv_node(8, fault_tenant_store(), FIXTURE_NODE_ID, FIXTURE_CORE_ID)
    .expect("auth plane")
    .with_default_tenant(TENANT);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth.install_snapshot(snap).expect("valid ACL snapshot");
  auth
}

/// Builds one control-plane store over a transparent fault client.
fn fault_tenant_store() -> ValkeyTenantStore<FaultClient> {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  TiKvTenantStore::new(FaultClient::new(MockTiKvClient::new(
    cluster,
    KeyspaceCodec::new(keyspace_id, "valkey"),
  )))
}

/// Builds one data client and keyspace under `prefix`.
fn fault_data_backend(prefix: &str) -> (FaultClient, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace(prefix).id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = FaultClient::new(MockTiKvClient::new(
    cluster,
    KeyspaceCodec::new(keyspace_id, prefix),
  ));
  (client, ValkeyKeyspace::new(keyspace_id, prefix))
}

/// Spawns one loopback server and returns its shared fault state.
fn spawn_server() -> io::Result<(ServerHandle, Rc<FaultState>)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let auth = auth_default_nopass();
  let (client, keyspace) = fault_data_backend("valkey");
  let fault = client.state();
  let server = ValkeyServer::new(Rc::new(auth), client, keyspace);
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok((ServerHandle { addr, stop }, fault))
}

fn encode_command(arg_li: &[&str]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg.as_bytes());
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn send(io: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  io.write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)
}

/// Reads one RESP frame, growing `buf` until a whole frame has arrived.
async fn read_frame(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let decoded = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      (Ok(Some(_)), pos) => {
        let raw = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(raw);
      }
      (Ok(None), _) | (Err(RespError::Incomplete), _) => {}
      (Err(err), _) => {
        return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string()));
      }
    }
    let (res, chunk) = io.read(vec![0_u8; 8192]).await;
    let cnt = res.map_err(io::Error::from)?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

/// Reads one RESP frame under the reply deadline.
///
/// # Panics
///
/// Panics when the reply fails or the deadline expires, which is how a broken
/// or truncated reply stream must surface.
async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, read_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the batch broke the reply stream"),
  }
}

#[hio::test]
async fn a_failed_batch_mget_replays_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed two readable string keys so the replay answers carry distinct
    // values that pin the wire order of the frames.
    send(&mut io, &encode_command(&["SET", "f2bs:k1", "v1"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_command(&["SET", "f2bs:k2", "v2"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;

    // The absorbed run reads both metadata rows in one multi-row `get`, so
    // the whole run rolls back with no reply and every frame must replay
    // through the dispatcher.
    fault.arm(GetFault::MultiRow);
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_command(&["GET", "f2bs:k1"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "f2bs:k2"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["PING"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "the leading frame must answer first: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv2\r\n",
      "the follower must answer in wire order: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}

#[hio::test]
async fn a_failed_batch_db_resolution_replays_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // On a cold core the run resolves the database map first, so failing the
    // first read rejects `ensure_db` for the whole run before any store opens
    // and every frame must replay through the dispatcher.
    fault.arm(GetFault::Any);
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_command(&["GET", "f2bs:cold:1"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "f2bs:cold:2"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["PING"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$-1\r\n",
      "the leading frame must answer first: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$-1\r\n", "the follower must answer next: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}
