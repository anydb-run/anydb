use core::{array::from_fn, cell::Cell, time::Duration};
use std::{
  collections::BTreeSet,
  env, fs,
  io::{Read, Result as IoResult, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, TcpStream, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  sync::OnceLock,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_server::{POOL_DRIVE_ID, PeerObjClient};
use anydb_obj_wal_rep::{ReplicaNode, WalRepStore};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::EngineId;
use anydb_srv::{
  config::{self, DaemonCfg, FileCfg},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, NvmeDeviceCfg, ResolvedRoles, validate_node_roles},
  server::{
    node_obj::{EcPoolLayout, decode_ec_pool_layout},
    obj_adapter::LocalDiskObj,
    run_generic_topology_until_unpinned,
  },
};
use clap_args::clap::Command;
use hio::{PlatDriver, Runtime, current_net_core, tcp};
use hio_chan::{CloseHandle, MRx, MTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint};
use hio_rpc::{MultiPathRpcClient, PathMeta, PlaneMask, RpcClient};

/// Lowest port handed out by the process-wide pool.
const PORT_RANGE_MIN: u16 = 20_000;
/// Exclusive upper bound of the process-wide pool.
const PORT_RANGE_MAX: u16 = 32_000;
/// Ports per node: peer, object RPC, spare.
const PEER_BLOCK_SPAN: u16 = 3;
/// Prime stride applied when an external socket occupies a pooled candidate port.
const CONFLICT_STRIDE: u16 = 61;
/// Ephemeral binds attempted before giving up on a contiguous peer block.
const EPHEMERAL_TRY_CNT: usize = 64;

thread_local! {
  static EC_TEST_SEQ: Cell<u64> = const { Cell::new(0) };
}

/// Blocking sender of the single-token port pool slot.
type PortPoolTx = MTx<mpmc::Ring<PortPool>>;
/// Blocking receiver of the single-token port pool slot.
type PortPoolRx = MRx<mpmc::Ring<PortPool>>;

/// Process-wide pool slot; holding the single token serializes allocation.
static PORT_POOL: OnceLock<(PortPoolTx, PortPoolRx)> = OnceLock::new();

/// Addresses and sockets of one isolated node.
struct NodeSlot {
  /// Peer listener base address.
  peer: SocketAddr,
  /// Admin listener address, or `127.0.0.1:0` when the node serves no admin endpoint.
  admin: SocketAddr,
  /// Sockets holding the node's ports.
  handoff: NodePortHandoff,
}

/// Slots and reserved ports returned by one allocation request.
type SlotBatch = (Vec<NodeSlot>, Vec<u16>);

/// Loopback address for `port`.
fn loopback(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

/// Mixes PID and wall-clock nanoseconds into an initial cursor across the pool range.
fn seed_cursor() -> u16 {
  let span = u64::from(PORT_RANGE_MAX - PORT_RANGE_MIN);
  let now_ns = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |d| {
      d.as_secs().wrapping_mul(1_000_000_000) ^ u64::from(d.subsec_nanos())
    });
  let mut mixed = u64::from(process::id()).wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ now_ns;
  mixed ^= mixed >> 30;
  mixed = mixed.wrapping_mul(0xBF58_476D_1CE4_E5B9);
  mixed ^= mixed >> 27;
  mixed = mixed.wrapping_mul(0x94D0_49BB_1331_11EB);
  mixed ^= mixed >> 31;
  let offset = u16::try_from(mixed % span).unwrap_or(0);
  PORT_RANGE_MIN + offset
}

/// Ports reserved by one live test, tracked so no two tests share a port.
struct PortPool {
  /// Next candidate base port of a run.
  cursor: u16,
  /// Ports currently handed out to live reservations.
  active: BTreeSet<u16>,
}

impl PortPool {
  /// Seeds the cursor with mixed PID and clock entropy so parallel processes spread out.
  fn new() -> Self {
    Self {
      cursor: seed_cursor(),
      active: BTreeSet::new(),
    }
  }

  /// Advances `cursor` modulo the pool span.
  fn advance_cursor(&mut self, step: u16) {
    let span = PORT_RANGE_MAX - PORT_RANGE_MIN;
    let rel = self.cursor.saturating_sub(PORT_RANGE_MIN) % span;
    self.cursor = PORT_RANGE_MIN + (rel + step % span) % span;
  }

  /// Reserves `span` consecutive free ports, advancing the cursor past them.
  fn take_run(&mut self, span: u16) -> Option<u16> {
    let last_base = PORT_RANGE_MAX.checked_sub(span)?;
    let total = last_base - PORT_RANGE_MIN + 1;
    let start = self.cursor.clamp(PORT_RANGE_MIN, last_base) - PORT_RANGE_MIN;
    for step in 0..total {
      let rel = (start + step) % total;
      let base = PORT_RANGE_MIN + rel;
      if (base..base + span).any(|port| self.active.contains(&port)) {
        continue;
      }
      self.active.extend(base..base + span);
      self.cursor = PORT_RANGE_MIN + (rel + span) % total;
      return Some(base);
    }
    None
  }

  /// Releases every port of `port_li` back into the free set.
  fn release(&mut self, port_li: impl IntoIterator<Item = u16>) {
    for port in port_li {
      self.active.remove(&port);
    }
  }

  /// Reserves and binds the next free peer block, bounding retries against external conflict.
  fn take_peer_block(&mut self) -> Option<(u16, [UdpSocket; 3])> {
    let max_tries = usize::from(PORT_RANGE_MAX - PORT_RANGE_MIN);
    for _ in 0..max_tries {
      let base = self.take_run(PEER_BLOCK_SPAN)?;
      if let Some(udp_li) = bind_peer_block(base) {
        return Some((base, udp_li));
      }
      self.release(base..base + PEER_BLOCK_SPAN);
      self.advance_cursor(CONFLICT_STRIDE);
    }
    None
  }

  /// Reserves and binds the next free admin TCP port, bounding retries against conflict.
  fn take_admin(&mut self) -> Option<(u16, TcpListener)> {
    let max_tries = usize::from(PORT_RANGE_MAX - PORT_RANGE_MIN);
    for _ in 0..max_tries {
      let port = self.take_run(1)?;
      if let Ok(listener) = TcpListener::bind(loopback(port)) {
        return Some((port, listener));
      }
      self.release([port]);
      self.advance_cursor(CONFLICT_STRIDE);
    }
    None
  }

  /// Allocates `node_cnt` nodes while holding every socket at once.
  fn alloc_nodes(&mut self, node_cnt: usize, with_admin: bool) -> Option<SlotBatch> {
    let mut slot_li = Vec::with_capacity(node_cnt);
    let mut port_li = Vec::with_capacity(node_cnt * 4);
    for _ in 0..node_cnt {
      let Some((base, udp_li)) = self.take_peer_block() else {
        self.release(port_li.iter().copied());
        return None;
      };
      port_li.extend(base..base + PEER_BLOCK_SPAN);
      let (admin, admin_sock) = if with_admin {
        let Some((port, listener)) = self.take_admin() else {
          drop(udp_li);
          self.release(port_li.iter().copied());
          return None;
        };
        port_li.push(port);
        (loopback(port), Some(listener))
      } else {
        (loopback(0), None)
      };
      slot_li.push(NodeSlot {
        peer: loopback(base),
        admin,
        handoff: NodePortHandoff {
          admin: admin_sock,
          peer_udp_li: Some(udp_li),
        },
      });
    }
    Some((slot_li, port_li))
  }
}

/// Guard that checks the [`PortPool`] token out of its channel slot.
struct PortPoolGuard {
  pool: Option<PortPool>,
}

impl PortPoolGuard {
  /// Blocks until the token is available.
  fn acquire() -> Self {
    let chan = port_pool_chan();
    let pool = chan.1.recv().expect("port pool token available");
    Self { pool: Some(pool) }
  }

  /// Borrows the checked-out pool.
  fn pool(&mut self) -> &mut PortPool {
    self.pool.as_mut().expect("port pool token held")
  }
}

impl Drop for PortPoolGuard {
  fn drop(&mut self) {
    if let Some(pool) = self.pool.take() {
      // The token returns even when an allocation panics, so peers never block forever.
      let _ = port_pool_chan().0.send(pool);
    }
  }
}

/// Channel endpoints of the process-wide pool token.
fn port_pool_chan() -> &'static (PortPoolTx, PortPoolRx) {
  PORT_POOL.get_or_init(|| {
    let (tx, rx) = mpmc::bounded_block(1);
    let _ = tx.try_send(PortPool::new());
    (tx, rx)
  })
}

/// Ports held by one test; returns them to the pool when the test ends.
struct PortReservation {
  /// Reserved ports in allocation order.
  port_li: Vec<u16>,
}

impl PortReservation {
  /// Wraps `port_li`, which stays reserved while the value lives.
  fn new(port_li: Vec<u16>) -> Self {
    Self { port_li }
  }
}

impl Drop for PortReservation {
  fn drop(&mut self) {
    if self.port_li.is_empty() {
      return;
    }
    let mut guard = PortPoolGuard::acquire();
    guard.pool().release(self.port_li.iter().copied());
  }
}

/// Pre-bound sockets that keep a node's ports exclusively held until the daemon binds them.
#[derive(Default)]
pub(super) struct NodePortHandoff {
  /// Admin TCP listener.
  admin: Option<TcpListener>,
  /// Peer block: peer, object RPC and spare UDP sockets.
  peer_udp_li: Option<[UdpSocket; 3]>,
}

impl NodePortHandoff {
  /// Rebinds the held sockets of one node, panicking when a port was leaked.
  fn rebind(peer: SocketAddr, admin: SocketAddr) -> Self {
    let peer_udp_li = bind_peer_block_at(peer).expect("rebind node peer block");
    let admin_sock =
      (admin.port() != 0).then(|| TcpListener::bind(admin).expect("rebind node admin listener"));
    Self {
      admin: admin_sock,
      peer_udp_li: Some(peer_udp_li),
    }
  }

  /// Drops every held socket so the daemon can bind them itself.
  pub(super) fn release(self) {
    let Self { admin, peer_udp_li } = self;
    drop(admin);
    drop(peer_udp_li);
  }

  /// Takes the admin listener so a test can keep the admin port occupied.
  pub(super) fn take_admin_listener(&mut self) -> Option<TcpListener> {
    self.admin.take()
  }

  /// Consumes the handoff while keeping the object RPC socket occupied.
  pub(super) fn into_occupied_obj_socket(mut self) -> UdpSocket {
    let [_, obj, _] = self.peer_udp_li.take().expect("peer block held");
    obj
  }
}

/// Binds the peer block anchored at `peer`: peer, object RPC and spare UDP sockets.
fn bind_peer_block_at(peer: SocketAddr) -> Option<[UdpSocket; 3]> {
  let sock0 = UdpSocket::bind(peer).ok()?;
  let ip = peer.ip();
  let obj_port = peer.port().checked_add(1)?;
  let spare_port = peer.port().checked_add(2)?;
  let sock1 = UdpSocket::bind(SocketAddr::new(ip, obj_port)).ok()?;
  let sock2 = UdpSocket::bind(SocketAddr::new(ip, spare_port)).ok()?;
  Some([sock0, sock1, sock2])
}

/// Binds the peer block at `base`: peer, object RPC and spare UDP sockets.
fn bind_peer_block(base: u16) -> Option<[UdpSocket; 3]> {
  bind_peer_block_at(loopback(base))
}

/// Binds a contiguous peer block on an OS-chosen ephemeral base port.
fn ephemeral_peer_block() -> Option<(SocketAddr, [UdpSocket; 3])> {
  for _ in 0..EPHEMERAL_TRY_CNT {
    let Ok(sock0) = UdpSocket::bind(loopback(0)) else {
      continue;
    };
    let base = sock0.local_addr().map_or(0, |addr| addr.port());
    if !(2..=u16::MAX - 2).contains(&base) {
      continue;
    }
    if let Ok(sock1) = UdpSocket::bind(loopback(base + 1))
      && let Ok(sock2) = UdpSocket::bind(loopback(base + 2))
    {
      return Some((loopback(base), [sock0, sock1, sock2]));
    }
  }
  None
}

/// OS-chosen slots used only when the `20_000..32_000` pool is exhausted.
fn ephemeral_slots(node_cnt: usize, with_admin: bool) -> SlotBatch {
  let mut slot_li = Vec::with_capacity(node_cnt);
  let mut used = BTreeSet::new();
  for _ in 0..node_cnt {
    let (peer, udp_li) = (0..EPHEMERAL_TRY_CNT)
      .find_map(|_| {
        let (addr, socks) = ephemeral_peer_block()?;
        let base = addr.port();
        if (base..base + PEER_BLOCK_SPAN).any(|p| used.contains(&p)) {
          return None;
        }
        used.extend(base..base + PEER_BLOCK_SPAN);
        Some((addr, socks))
      })
      .expect("ephemeral 3-port peer block");
    let (admin, admin_sock) = if with_admin {
      let mut rejected = Vec::new();
      let mut picked = None;
      for _ in 0..EPHEMERAL_TRY_CNT {
        let listener = TcpListener::bind(loopback(0)).expect("ephemeral admin listener");
        let addr = listener.local_addr().expect("ephemeral admin addr");
        if used.insert(addr.port()) {
          picked = Some((addr, Some(listener)));
          break;
        }
        // Keep colliding listeners held across retries so the OS allocates a fresh port.
        rejected.push(listener);
      }
      picked.expect("disjoint ephemeral admin listener")
    } else {
      (loopback(0), None)
    };
    slot_li.push(NodeSlot {
      peer,
      admin,
      handoff: NodePortHandoff {
        admin: admin_sock,
        peer_udp_li: Some(udp_li),
      },
    });
  }
  (slot_li, Vec::new())
}

/// Allocates `node_cnt` mutually disjoint nodes with all sockets held.
fn alloc_slots(node_cnt: usize, with_admin: bool) -> SlotBatch {
  let mut guard = PortPoolGuard::acquire();
  let pooled = guard.pool().alloc_nodes(node_cnt, with_admin);
  drop(guard);
  pooled.unwrap_or_else(|| ephemeral_slots(node_cnt, with_admin))
}

/// Reserved ports plus the sockets of one node.
pub(super) struct NodePorts {
  /// Peer listener base address.
  pub(super) peer: SocketAddr,
  /// Admin listener address, or `127.0.0.1:0` when no admin endpoint is served.
  pub(super) admin: SocketAddr,
  /// Sockets holding the node's ports until taken.
  handoff: Option<NodePortHandoff>,
  /// Reservations returned to the pool when the test ends.
  _reservation: PortReservation,
}

impl NodePorts {
  /// Allocates one node; `with_admin` also reserves a TCP admin port.
  pub(super) fn alloc(with_admin: bool) -> Self {
    let (mut slot_li, port_li) = alloc_slots(1, with_admin);
    let slot = slot_li.pop().expect("one node slot");
    Self {
      peer: slot.peer,
      admin: slot.admin,
      handoff: Some(slot.handoff),
      _reservation: PortReservation::new(port_li),
    }
  }

  /// Takes the socket handoff, returning an empty guard once it was taken.
  pub(super) fn take_handoff(&mut self) -> NodePortHandoff {
    self.handoff.take().unwrap_or_default()
  }

  /// Rebinds the held sockets so the ports stay owned across a restart.
  pub(super) fn rebind_handoff(&mut self) {
    assert!(
      self.handoff.is_none(),
      "node port rebind requires the previous handoff to be consumed"
    );
    self.handoff = Some(NodePortHandoff::rebind(self.peer, self.admin));
  }
}

/// Reserved ports plus the sockets of `N` mutually disjoint nodes.
pub(super) struct ClusterPorts<const N: usize> {
  /// Peer listener base addresses.
  pub(super) peer_li: [SocketAddr; N],
  /// Admin listener addresses.
  pub(super) admin_li: [SocketAddr; N],
  /// Per-node socket handoffs, taken by the node spawns.
  handoff_li: [Option<NodePortHandoff>; N],
  /// Reservations returned to the pool when the test ends.
  _reservation: PortReservation,
}

impl<const N: usize> ClusterPorts<N> {
  /// Allocates `N` nodes atomically, holding every socket at once.
  pub(super) fn alloc() -> Self {
    let (slot_li, port_li) = alloc_slots(N, true);
    let mut peer_li = [loopback(0); N];
    let mut admin_li = [loopback(0); N];
    let mut slot_iter = slot_li.into_iter();
    let handoff_li = from_fn(|idx| {
      let slot = slot_iter.next()?;
      peer_li[idx] = slot.peer;
      admin_li[idx] = slot.admin;
      Some(slot.handoff)
    });
    Self {
      peer_li,
      admin_li,
      handoff_li,
      _reservation: PortReservation::new(port_li),
    }
  }

  /// Takes node `idx`'s socket handoff, returning an empty guard once it was taken.
  pub(super) fn take_handoff(&mut self, idx: usize) -> NodePortHandoff {
    self.handoff_li[idx].take().unwrap_or_default()
  }

  /// Rebinds node `idx`'s sockets so its ports stay owned across a restart.
  pub(super) fn rebind_handoff(&mut self, idx: usize) {
    assert!(
      self.handoff_li[idx].is_none(),
      "cluster port rebind requires the previous handoff to be consumed"
    );
    self.handoff_li[idx] = Some(NodePortHandoff::rebind(
      self.peer_li[idx],
      self.admin_li[idx],
    ));
  }
}

pub(super) fn unique_dir(tag: &str) -> PathBuf {
  let seq = EC_TEST_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-ec-{tag}-{}-{nonce}-{seq}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir).expect("create temp dir");
  dir
}

pub(super) fn base_obj_cfg(dir: &Path) -> DaemonCfg {
  base_obj_cfg_with_admin(dir, loopback(0))
}

pub(super) fn base_obj_cfg_with_admin(dir: &Path, admin_listen: SocketAddr) -> DaemonCfg {
  let matches = config::configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd"])
    .expect("default matches");
  let mut cfg = config::build_cfg(&matches, FileCfg::default()).expect("default daemon cfg");
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.worker_core_cnt = 1;
  cfg.engine.shared.node_id = Some(1);
  cfg.admin_listen = admin_listen;
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  cfg
}

pub(super) fn obj_addr(peer_base: SocketAddr) -> SocketAddr {
  SocketAddr::new(peer_base.ip(), peer_base.port() + 1)
}

fn http_req(addr: SocketAddr, req: &str) -> IoResult<String> {
  let mut s = TcpStream::connect_timeout(&addr, Duration::from_secs(1))?;
  s.set_read_timeout(Some(Duration::from_secs(1)))?;
  s.set_write_timeout(Some(Duration::from_secs(1)))?;
  s.write_all(req.as_bytes())?;
  let mut buf = String::new();
  s.read_to_string(&mut buf)?;
  Ok(buf)
}

pub(super) fn is_healthz_ready(addr: SocketAddr) -> bool {
  let req = format!("GET /healthz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
  http_req(addr, &req).is_ok_and(|r| r.starts_with("HTTP/1.1 200"))
}

pub(super) fn make_3node_ec_cfgs(
  dirs: [&Path; 3],
  peers: [SocketAddr; 3],
  admins: [SocketAddr; 3],
  ec_k: u8,
  ec_m: u8,
) -> Vec<DaemonCfg> {
  let obj_peers: Vec<SocketAddr> = peers.iter().map(|&p| obj_addr(p)).collect();
  (0..3)
    .map(|i| {
      let mut cfg = base_obj_cfg_with_admin(dirs[i], admins[i]);
      cfg.engine.shared.node_id = Some((i + 1) as u32);
      cfg.node.peer_listen = Some(peers[i]);
      cfg.node.obj_peer_li = obj_peers.clone();
      cfg.node.nvme_li = vec![
        NvmeDeviceCfg {
          path: dirs[i].join("d0"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
        NvmeDeviceCfg {
          path: dirs[i].join("d1"),
          io_budget_cost: 2048,
          ec_k,
          ec_m,
        },
      ];
      fs::create_dir_all(&cfg.node.nvme_li[0].path).expect("d0");
      fs::create_dir_all(&cfg.node.nvme_li[1].path).expect("d1");
      cfg
    })
    .collect()
}

pub(super) fn spawn_node_with_handoff(
  cfg: DaemonCfg,
  handoff: NodePortHandoff,
) -> (CloseHandle<mpmc::Null>, JoinHandle<SrvResult<()>>) {
  let (stop_tx, stop_rx) = mpmc::null_async();
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      // The daemon binds every listener itself, so the held sockets go first.
      handoff.release();
      run_generic_topology_until_unpinned(cfg, stop_rx)
    })
    .expect("spawn node thread");
  (stop_tx, handle)
}

pub(super) fn assert_tcp_released(addr: SocketAddr) {
  assert!(
    TcpStream::connect(addr).is_err(),
    "admin listener at {addr} must be closed after shutdown"
  );
  Runtime::new()
    .expect("rt tcp probe")
    .block_on(Box::pin(async {
      let _l = tcp::listen(addr).expect("tcp listener must be rebindable");
    }));
}

pub(super) fn wait_all_ready(admins: &[SocketAddr]) -> bool {
  let deadline = Instant::now() + Duration::from_secs(25);
  while Instant::now() < deadline {
    if admins.iter().all(|&a| is_healthz_ready(a)) {
      return true;
    }
    std_sleep(Duration::from_millis(25));
  }
  false
}

pub(super) async fn connect_pool_cli(
  ep: &PlainEndpoint<PlatDriver>,
  peer_base: SocketAddr,
) -> PeerObjClient<PlatDriver> {
  let conn = ep.connect(obj_addr(peer_base)).await.expect("connect peer");
  bulk_peer(RpcClient::new(conn), POOL_DRIVE_ID, Duration::from_secs(5))
}

/// Builds a single-path `BULK` remote client targeting `drive_id` over `rpc`.
pub(super) fn bulk_peer<S>(
  rpc: RpcClient<PlatDriver>,
  drive_id: u16,
  timeout: Duration,
) -> PeerObjClient<PlatDriver, S> {
  let conn = rpc.as_conn_client().conn().clone();
  let addr = conn.peer_addr();
  let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
  let meta = PathMeta::new(addr).with_planes(PlaneMask::BULK);
  mp.add_path(meta, conn.clone())
    .expect("single bulk path fits");
  PeerObjClient::remote_conn_drive_multipath(mp, vec![(addr, conn)], drive_id, timeout)
    .expect("bulk client exposes one path")
}

pub(super) fn bind_client_ep(core_id: u8) -> PlainEndpoint<PlatDriver> {
  PlainEndpoint::bind(
    current_net_core(),
    loopback(0),
    PlainCfg::new(DcidRoute::new(0, core_id)),
  )
  .expect("ep")
}

pub(super) fn read_replicated_layout(dirs: [&Path; 3]) -> EcPoolLayout {
  let runtime = Runtime::new().expect("rt layout");
  runtime.block_on(Box::pin(async {
    let raw_key = ObjKey::parse("sys/node/pool_layout").expect("lk");
    let meta_key = ObjKey::parse("m/sys/node/pool_layout").expect("mk");
    let mut replicas = Vec::with_capacity(3);
    let mut meta_present = 0_usize;
    for (idx, dir) in dirs.iter().enumerate() {
      let mut disks = Vec::new();
      for name in ["d0", "d1"] {
        disks.push(
          DiskObjStore::open_dir(DiskCfg::new(dir.join(name).join("obj-core-0")))
            .await
            .expect("open test directory"),
        );
      }
      disks.sort_unstable_by_key(DiskObjStore::vol_uuid);
      let other = disks.pop().expect("secondary");
      assert!(matches!(other.get(&meta_key).await, Err(ObjErr::NotFound)));
      assert!(matches!(other.get(&raw_key).await, Err(ObjErr::NotFound)));
      let disk = disks.pop().expect("primary");
      assert!(
        matches!(disk.get(&raw_key).await, Err(ObjErr::NotFound)),
        "multi-host node {idx} must not write un-replicated raw sys/node/pool_layout"
      );
      match disk.get(&meta_key).await {
        Ok(obj) => {
          assert!(
            !obj.data.is_empty(),
            "node {idx} replicated pool_layout must be non-empty"
          );
          meta_present += 1;
        }
        Err(ObjErr::NotFound) => {}
        Err(err) => panic!("node {idx} unexpected disk read error for pool_layout: {err}"),
      }
      replicas.push(ReplicaNode::new(format!("n{idx}"), LocalDiskObj::new(disk)));
    }
    assert!(
      meta_present >= 2,
      "replicated pool_layout must exist on quorum (>=2) drives, got {meta_present}"
    );
    let wal = WalRepStore::with_writer_id(replicas, 1).expect("wal");
    let data = wal.get(&raw_key).await.expect("get replicated layout").data;
    decode_ec_pool_layout(&data).expect("decode replicated PECL layout")
  }))
}

pub(super) fn make_local_ec_cfg_with_addrs(
  dir: &Path,
  peer: SocketAddr,
  admin: SocketAddr,
  ec_k: u8,
  ec_m: u8,
) -> (DaemonCfg, ResolvedRoles) {
  let mut cfg = base_obj_cfg_with_admin(dir, admin);
  cfg.node.peer_listen = Some(peer);
  cfg.node.nvme_li = vec![
    NvmeDeviceCfg {
      path: dir.join("d0"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
    NvmeDeviceCfg {
      path: dir.join("d1"),
      io_budget_cost: 2048,
      ec_k,
      ec_m,
    },
  ];
  for d in &cfg.node.nvme_li {
    fs::create_dir_all(&d.path).expect("create drive dir");
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  (cfg, roles)
}

pub(super) fn make_local_ec_cfg_with_ports(
  dir: &Path,
  ports: &NodePorts,
  ec_k: u8,
  ec_m: u8,
) -> (DaemonCfg, ResolvedRoles) {
  make_local_ec_cfg_with_addrs(dir, ports.peer, ports.admin, ec_k, ec_m)
}
