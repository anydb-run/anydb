//! Budget-break pending preservation and replay interleaving over the loopback
//! transport.
//!
//! Two boundary contracts of the pipeline batch loop:
//!
//! 1. A batch that fills the squash frame budget while an absorbed run rolls
//!    back (`replied = 0`) hands the whole run to the replay queue. The budget
//!    break must not fire before that queue has drained, otherwise every
//!    queued frame is dropped unanswered and the peer waits forever.
//! 2. While replay frames wait, the loop must not claim a new run off the wire
//!    buffer: the absorbed run would answer frames that were pipelined after
//!    the queued ones ahead of them, so the reply order would drift from the
//!    request order.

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

/// Frame budget of one batch, mirroring the crate-internal squash cap.
const BUDGET_FRAME: usize = 64;

/// Cluster node identifier of the fixture plane.
const FIXTURE_NODE_ID: u32 = 1;
/// Worker core identifier of the fixture plane.
const FIXTURE_CORE_ID: u32 = 0;

/// One armed read fault of a shared client state.
struct FaultState {
  /// Whether the next multi-row read fails; a point read never consumes it.
  armed: Cell<bool>,
}

impl FaultState {
  /// Arms one fault for the next multi-row read.
  fn arm_multi_row(&self) {
    self.armed.set(true);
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
        armed: Cell::new(false),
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
    if req.key_li.len() >= 2 && self.state.armed.get() {
      self.state.armed.set(false);
      return Err(KvError::Coprocessor("injected storage read failure"));
    }
    self.inner.get(req).await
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

/// Encodes one bulk-string reply body for `val`.
fn bulk_reply(val: &str) -> Vec<u8> {
  let mut raw = format!("${}\r\n", val.len()).into_bytes();
  raw.extend_from_slice(val.as_bytes());
  raw.extend_from_slice(b"\r\n");
  raw
}

#[hio::test]
async fn a_full_budget_batch_with_a_failed_run_answers_every_frame_in_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed exactly one readable string key per frame of the full batch, so
    // every replay answer carries the value that pins its wire position.
    let key_li: Vec<String> = (0..BUDGET_FRAME)
      .map(|idx| format!("f2bt:full:k{idx}"))
      .collect();
    let mut seed = Vec::new();
    for (idx, key) in key_li.iter().enumerate() {
      seed.extend_from_slice(encode_command(&["SET", key, &format!("v{idx}")]).as_slice());
    }
    send(&mut io, &seed).await.expect("seed pipeline");
    for _ in 0..BUDGET_FRAME {
      let raw = read_reply(&mut io, &mut buf).await;
      assert_eq!(raw, b"+OK\r\n", "seed drift: {:?}", raw);
    }

    // One write carries exactly the frame budget of the batch, so the absorbed
    // run fills the budget and its failed multi-row read rolls the whole run
    // back with `replied = 0`. Every frame must still answer in wire order
    // through the dispatcher instead of being dropped at the budget break.
    fault.arm_multi_row();
    let mut pipeline = Vec::new();
    for key in &key_li {
      pipeline.extend_from_slice(encode_command(&["GET", key]).as_slice());
    }
    send(&mut io, &pipeline).await.expect("full pipeline");

    for (idx, key) in key_li.iter().enumerate() {
      let expect = bulk_reply(&format!("v{idx}"));
      let raw = read_reply(&mut io, &mut buf).await;
      assert_eq!(raw, expect, "frame {idx} ({key}) drifted out of wire order");
    }

    // The connection must stay alive and aligned, not park with a truncated
    // reply stream.
    send(&mut io, &encode_command(&["PING"]))
      .await
      .expect("ping");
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
async fn a_terminated_run_replays_the_buffered_follower_in_wire_order() {
  let (handle, fault) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed the two read keys and the trailing read key; the mid-pipeline write
    // target stays unset so the SET itself proves the replay kept its
    // semantics.
    for (key, val) in [
      ("f2bt:mix:a", "wa"),
      ("f2bt:mix:b", "wb"),
      ("f2bt:mix:d", "wd"),
    ] {
      send(&mut io, &encode_command(&["SET", key, val]))
        .await
        .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    // One write: two `GET` frames, then the run-terminating `SET`, then one
    // more `GET` that stays in the wire buffer behind the terminator. The
    // failed run rolls back into the replay queue, and the queue must drain
    // before any frame pulled from the wire buffer may answer.
    fault.arm_multi_row();
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_command(&["GET", "f2bt:mix:a"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "f2bt:mix:b"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["SET", "f2bt:mix:c", "wc"]).as_slice());
    pipeline.extend_from_slice(encode_command(&["GET", "f2bt:mix:d"]).as_slice());
    send(&mut io, &pipeline).await.expect("mixed pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, bulk_reply("wa"), "the leading frame must answer first");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw,
      bulk_reply("wb"),
      "the queued follower must answer before the buffered one"
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "the SET must answer as a SET: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw,
      bulk_reply("wd"),
      "the buffered follower must answer last: {:?}",
      raw
    );

    // The replayed SET kept its write semantics.
    send(&mut io, &encode_command(&["GET", "f2bt:mix:c"]))
      .await
      .expect("verify");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, bulk_reply("wc"), "the replayed SET must persist");

    send(&mut io, &encode_command(&["PING"]))
      .await
      .expect("ping");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}
