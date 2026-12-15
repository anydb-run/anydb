//! Non-EOF `SYNC` snapshot streaming over the loopback transport.
//!
//! A replica without the `eof` capability reads one length-prefixed bulk
//! string, so the exact body length must precede the body. The transfer
//! therefore walks the pinned snapshot twice — a counting pass measures the
//! body while discarding every encoded chunk and a streaming pass sends the
//! same chunks to the wire — instead of buffering the whole database in one
//! `Vec`. The doubled snapshot page reads are the observable of that shape.

use anydb_base::AuthCredential;
mod support;

use core::str;
use std::{
  cell::Cell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, KeyspaceId, TimeoutBudget};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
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
use anydb_valkey_repl::DEFAULT_RDB_CHUNK_BYTES;
use anydb_valkey_server::{ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyServer};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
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

/// Seeded string keys of the snapshot payload.
const KEY_CNT: usize = 300;
/// Body bytes of one seeded key, so the payload crosses several chunk bounds.
const VALUE_BYTES: usize = 1024;

/// Cursor page fills of one whole pass over the seeded snapshot.
///
/// [`SNAPSHOT_PAGE_CNT`] is 256, so 300 keys page as 256 + 44 + one empty
/// closing page: three reads per pass, six for the counting plus the streaming
/// pass. A transfer that buffered the whole body stopped at three.
const PASS_PAGE_FILL_CNT: u64 = 3;

/// Counting read state shared between the server client and the test.
#[derive(Default)]
struct ReadCount {
  get: Cell<u64>,
  scan: Cell<u64>,
}

/// Key-value client that forwards every call and counts the snapshot reads.
#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  count: Rc<ReadCount>,
}

impl CountingClient {
  /// Wraps one simulator client with a fresh counter.
  fn new(inner: MockTiKvClient, count: Rc<ReadCount>) -> Self {
    Self { inner, count }
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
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

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.count.get.set(self.count.get.get().saturating_add(1));
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.count.scan.set(self.count.scan.get().saturating_add(1));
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

/// Builds the fixture login plane with the passwordless default user.
///
/// The control plane shares the counting client type, so the server keeps one
/// client generic parameter.
fn auth_default_nopass(count: &Rc<ReadCount>) -> ValkeyAuthPlane<CountingClient> {
  let control = MockCluster::new();
  let raw = control.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let control_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let auth = ValkeyAuth::with_tikv_node(
    8,
    TiKvTenantStore::new(CountingClient::new(
      MockTiKvClient::new(control, KeyspaceCodec::new(control_id, "valkey")),
      Rc::clone(count),
    )),
    1,
    0,
  )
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

/// Spawns one loopback server whose data client counts its reads.
fn spawn_server() -> io::Result<(ServerHandle, Rc<ReadCount>)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let count = Rc::new(ReadCount::default());
  let auth = auth_default_nopass(&count);
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = CountingClient::new(
    MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
    Rc::clone(&count),
  );
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    ValkeyKeyspace::new(keyspace_id, "valkey"),
    STRING_CHUNK_BYTES,
    cluster,
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth), backend);
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok((ServerHandle { addr, stop }, count))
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
    let (res, chunk) = io.read(vec![0_u8; 65_536]).await;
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
/// or truncated snapshot transfer must surface.
async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, read_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the snapshot transfer stalled"),
  }
}

/// Reads one snapshot bulk answer: the `$<len>\r\n` header followed by exactly
/// `len` body bytes.
///
/// The RDB body itself ends at its CRC trailer, so the read stops at the
/// declared length instead of waiting for a terminator.
///
/// # Panics
///
/// Panics when the header or the body fails to arrive before the deadline.
async fn read_snapshot_bulk(io: &mut TcpStream, buf: &mut Vec<u8>) -> (usize, usize) {
  let header_end = loop {
    if let Some(pos) = buf.windows(2).position(|pair| pair == b"\r\n") {
      break pos;
    }
    fill_buf(io, buf).await;
  };
  assert_eq!(buf[0], b'$', "a non-EOF sync answers one bulk string");
  let declared: usize = str::from_utf8(&buf[1..header_end])
    .expect("decimal length")
    .parse()
    .expect("bulk length");
  let body_end = header_end + 2 + declared;
  while buf.len() < body_end {
    fill_buf(io, buf).await;
  }
  (declared, body_end)
}

/// Refills `buf` once, failing the transfer at EOF or past the deadline.
///
/// # Panics
///
/// Panics when the peer closes the transfer or the deadline expires.
async fn fill_buf(io: &mut TcpStream, buf: &mut Vec<u8>) {
  let read = timeout(REPLY_WAIT, io.read(vec![0_u8; 65_536])).await;
  let (res, chunk) = match read {
    Ok(pair) => pair,
    Err(_) => panic!("reply deadline exceeded; the snapshot transfer stalled"),
  };
  let cnt = res.expect("snapshot read");
  if cnt == 0 {
    panic!("peer closed the snapshot transfer early");
  }
  buf.extend_from_slice(&chunk[..cnt]);
}

#[hio::test]
async fn a_non_eof_sync_streams_the_snapshot_without_whole_database_buffering() {
  let (handle, count) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed a payload several times larger than one streamed chunk, so the
    // buffered form the old path used would hold the whole database at once.
    let value = String::from_utf8(vec![b'x'; VALUE_BYTES]).expect("ascii value");
    for idx in 0..KEY_CNT {
      send(
        &mut io,
        &encode_command(&["SET", &format!("sync:k{idx:03}"), value.as_str()]),
      )
      .await
      .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    let scan_before = count.scan.get();
    // Legacy `SYNC` carries no `eof` capability, so the answer is the legacy
    // length-prefixed bulk string and the transfer needs the exact length.
    send(&mut io, &encode_command(&["SYNC"]))
      .await
      .expect("sync");
    let (declared, body_end) = read_snapshot_bulk(&mut io, &mut buf).await;
    assert_eq!(
      buf.len(),
      body_end,
      "the declared length must cover the streamed payload exactly"
    );
    assert!(
      declared > DEFAULT_RDB_CHUNK_BYTES,
      "the payload must cross chunk bounds: {declared}"
    );

    // Two passes page the snapshot twice: the counting pass measures the body
    // through discarded chunks before one byte reaches the wire, so the whole
    // database never sits in one buffer.
    let scan_delta = count.scan.get().saturating_sub(scan_before);
    assert!(
      scan_delta >= PASS_PAGE_FILL_CNT * 2,
      "the counting pass plus the streaming pass must page the snapshot twice: {scan_delta}"
    );
  }
  handle.stop.trigger();
}
