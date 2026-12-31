//! Pure in-memory sockets, stream pipes, datagram fabric and buffer pool.
//!
//! Nothing here touches the operating system: a stream connection is a pair of
//! byte rings, a datagram destination is a queue on another endpoint, and a
//! managed buffer is a chunk borrowed from a fixed pool. The fabric is
//! deterministic and `!Send + !Sync`, so it runs unchanged under Miri.

use std::{
  collections::{BTreeSet, VecDeque},
  io,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
  path::PathBuf,
  time::Duration,
};

use hio_trait::{Domain, IoResult, SockCfg, SockKeepAlive, SockType};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::error::err;

/// First ephemeral port handed out by a `:0` datagram bind.
const UDP_PORT_BASE: u16 = 50000;
/// First ephemeral port handed out by a `:0` stream bind.
const TCP_PORT_BASE: u16 = 40000;
/// Default segment payload of a coalesced datagram send.
const GSO_SEG_MAX: u16 = 1472;

/// Endpoint was closed or never existed.
const TXT_NO_EP: &str = "socket endpoint is closed";
/// A stream operation ran on a socket that never connected.
const TXT_NO_PIPE: &str = "socket is not connected";
/// A stream operation ran on a datagram socket, or the reverse.
const TXT_WRONG_TYPE: &str = "socket transport mismatch";
/// The address is bound by another socket without reuse.
const TXT_ADDR_IN_USE: &str = "address already in use";
/// No listener accepted the connect request.
const TXT_REFUSED: &str = "connection refused";
/// No operation is queued for the endpoint.
const TXT_WOULD_BLOCK: &str = "no operation is queued";
/// The socket was not bound before an address lookup.
const TXT_NOT_BOUND: &str = "socket is not bound";
/// The socket was not put into listen mode.
const TXT_NOT_LISTENER: &str = "socket is not listening";
/// The peer closed its write direction.
const TXT_BROKEN_PIPE: &str = "peer closed the connection";
/// The local endpoint shut its write direction.
const TXT_WRITE_CLOSED: &str = "write direction is closed";
/// The length does not fit the address space.
const TXT_TOO_LARGE: &str = "buffer does not fit the address space";
/// A write exceeded the pipe high-water mark.
const TXT_PIPE_FULL: &str = "stream pipe high-water mark exceeded";

/// Address reported for a UDS endpoint, which has no network address.
pub(crate) fn dummy_addr() -> SocketAddr {
  SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0))
}

/// Loopback address of `domain` at `port`.
fn loopback_addr(domain: Domain, port: u16) -> SocketAddr {
  match domain {
    Domain::V4 => SocketAddr::from((Ipv4Addr::LOCALHOST, port)),
    Domain::V6 => SocketAddr::from((Ipv6Addr::LOCALHOST, port)),
  }
}

/// Local address of a connection accepted at `dst`.
///
/// A wildcard listener owns no concrete address, so the accepted socket takes
/// the address the client dialed; dialing an unspecified address reaches the
/// local host, which is loopback.
fn accepted_local(domain: Domain, dst: SocketAddr) -> SocketAddr {
  if dst.ip().is_unspecified() {
    loopback_addr(domain, dst.port())
  } else {
    dst
  }
}

/// Whether a socket bound to `bound` receives datagrams sent to `dst`.
///
/// An unspecified address matches every local address of its family, and two
/// loopback addresses of the same family match each other.
fn addr_match(bound: SocketAddr, dst: SocketAddr) -> bool {
  if bound.port() != dst.port() || bound.is_ipv4() != dst.is_ipv4() {
    return false;
  }
  let bound_ip = bound.ip();
  bound_ip.is_unspecified()
    || bound_ip == dst.ip()
    || (bound_ip.is_loopback() && dst.ip().is_loopback())
}

/// One datagram waiting in a receive queue.
struct MockDatagram {
  data: Vec<u8>,
  src: SocketAddr,
  gso_seg: u16,
  ecn: u8,
}

/// Datagram socket state.
struct MockUdpState {
  local_addr: Option<SocketAddr>,
  peer_addr: Option<SocketAddr>,
  gro: bool,
  gso_max_seg: u16,
  tos_ecn: u8,
  rx_queue: VecDeque<MockDatagram>,
}

impl MockUdpState {
  fn new() -> Self {
    Self {
      local_addr: None,
      peer_addr: None,
      gro: false,
      gso_max_seg: GSO_SEG_MAX,
      tos_ecn: 0,
      rx_queue: VecDeque::new(),
    }
  }
}

/// Default IPv4 hop limit reported by `sock_ip_ttl`.
const DEFAULT_IP_TTL: u32 = 64;

/// Extended socket options tracked per endpoint.
#[derive(Clone)]
pub(crate) struct MockSockExtOpt {
  pub(crate) keepalive: SockKeepAlive,
  pub(crate) linger: Option<Duration>,
  pub(crate) broadcast: bool,
  pub(crate) ip_ttl: u32,
  pub(crate) multicast_v4: HashSet<(Ipv4Addr, Ipv4Addr)>,
}

impl Default for MockSockExtOpt {
  fn default() -> Self {
    Self {
      keepalive: SockKeepAlive::default(),
      linger: None,
      broadcast: false,
      ip_ttl: DEFAULT_IP_TTL,
      multicast_v4: HashSet::new(),
    }
  }
}

/// Control message packet carrying payload and transferred handles across UDS.
pub(crate) struct MockPassPacket {
  pub(crate) payload: Vec<u8>,
  pub(crate) handle_li: Vec<u64>,
}

/// One direction of a stream pipe: a byte queue with a read cursor.
///
/// Reads and writes are single `memcpy`s; the consumed prefix is compacted
/// once it exceeds half the buffer so `buf` does not grow with total traffic.
struct ByteRing {
  buf: Vec<u8>,
  head: usize,
}

impl ByteRing {
  fn new() -> Self {
    Self {
      buf: Vec::new(),
      head: 0,
    }
  }

  fn len(&self) -> usize {
    self.buf.len() - self.head
  }

  fn is_empty(&self) -> bool {
    self.head == self.buf.len()
  }

  fn clear(&mut self) {
    self.buf.clear();
    self.head = 0;
  }

  fn write(&mut self, src: &[u8]) {
    self.buf.extend_from_slice(src);
  }

  /// Copies up to `dst.len()` queued bytes out and consumes them.
  fn read_into(&mut self, dst: &mut [u8]) -> usize {
    let n = dst.len().min(self.len());
    if n == 0 {
      return 0;
    }
    dst[..n].copy_from_slice(&self.buf[self.head..self.head + n]);
    self.head += n;
    if self.head == self.buf.len() {
      self.buf.clear();
      self.head = 0;
    } else if self.head * 2 >= self.buf.len() {
      self.buf.drain(..self.head);
      self.head = 0;
    }
    n
  }

  /// Copies up to `dst.len()` queued bytes out without consuming them.
  fn peek_into(&self, dst: &mut [u8]) -> usize {
    let n = dst.len().min(self.len());
    dst[..n].copy_from_slice(&self.buf[self.head..self.head + n]);
    n
  }
}

/// One directional pair of byte rings shared by the two ends of a stream.
struct StreamPipe {
  /// `ring[s]` holds bytes written by end `s` for end `1 - s`.
  ring: [ByteRing; 2],
  /// `pass_queue[s]` holds handle-carrying messages sent by end `s` for end `1 - s`.
  pass_queue: [VecDeque<MockPassPacket>; 2],
  /// `read_open[s]` is false once end `s` shut its read direction.
  read_open: [bool; 2],
  /// `write_open[s]` is false once end `s` shut its write direction.
  write_open: [bool; 2],
  /// `live[s]` is false once end `s` was closed.
  live: [bool; 2],
}

impl StreamPipe {
  fn new() -> Self {
    Self {
      ring: [ByteRing::new(), ByteRing::new()],
      pass_queue: [VecDeque::new(), VecDeque::new()],
      read_open: [true; 2],
      write_open: [true; 2],
      live: [true; 2],
    }
  }
}

/// Stream endpoint state.
struct StreamEnd {
  pipe: Option<usize>,
  side: u8,
  listener: bool,
  accept_sq: VecDeque<u64>,
  uds_path: Option<PathBuf>,
}

impl StreamEnd {
  fn new() -> Self {
    Self {
      pipe: None,
      side: 0,
      listener: false,
      accept_sq: VecDeque::new(),
      uds_path: None,
    }
  }
}

/// Transport-specific state of one endpoint.
enum EpKind {
  Stream(StreamEnd),
  Udp(MockUdpState),
  /// Private idle-batch poller; readiness is a fabric generation change.
  #[cfg(feature = "idle")]
  Poll {
    seen_gen: u64,
  },
}

/// One endpoint of the in-memory fabric.
struct MockEp {
  domain: Domain,
  ty: SockType,
  cfg: SockCfg,
  ext_opt: MockSockExtOpt,
  local_addr: Option<SocketAddr>,
  peer_addr: Option<SocketAddr>,
  kind: EpKind,
}

/// Index key of a bound address: address family plus port.
fn port_key(addr: SocketAddr) -> (bool, u16) {
  (addr.is_ipv4(), addr.port())
}

/// Appends `ep_id` to its port bucket, skipping unbound port `0`.
fn port_push(map: &mut HashMap<(bool, u16), BTreeSet<u64>>, ep_id: u64, addr: SocketAddr) {
  if addr.port() == 0 {
    return;
  }
  map.entry(port_key(addr)).or_default().insert(ep_id);
}

/// Removes `ep_id` from its port bucket in O(log K), dropping a bucket that became empty.
fn port_remove(map: &mut HashMap<(bool, u16), BTreeSet<u64>>, ep_id: u64, addr: SocketAddr) {
  if addr.port() == 0 {
    return;
  }
  let key = port_key(addr);
  if let Some(set) = map.get_mut(&key) {
    set.remove(&ep_id);
    if set.is_empty() {
      map.remove(&key);
    }
  }
}

/// Whether two bound addresses overlap in the sense that a second bind would
/// collide with the first: wildcard covers its whole family, and loopback
/// addresses of a family cover each other.
fn addr_overlap(a: SocketAddr, b: SocketAddr) -> bool {
  addr_match(a, b) || addr_match(b, a)
}

/// Deterministic in-memory network fabric.
pub(crate) struct MockNet {
  ep_map: HashMap<u64, MockEp>,
  /// `(is_v4, port)` -> bound stream endpoint ids.
  tcp_port_map: HashMap<(bool, u16), BTreeSet<u64>>,
  /// `(is_v4, port)` -> bound datagram endpoint ids.
  udp_port_map: HashMap<(bool, u16), BTreeSet<u64>>,
  next_ep_id: u64,
  pipe_li: Vec<StreamPipe>,
  vacant_pipe_li: Vec<usize>,
  tcp_port: u16,
  udp_port: u16,
  uds_map: HashMap<PathBuf, u64>,
  /// High-water mark of one stream pipe direction, in bytes.
  pipe_cap: usize,
  /// Largest datagram the fabric carries, or zero for no limit.
  udp_max_dgram: usize,
  /// Fabric mutation counter observed by [EpKind::Poll] endpoints.
  read_gen: u64,
}

impl MockNet {
  /// Creates a fabric holding no endpoint.
  pub(crate) fn new(pipe_cap: usize) -> Self {
    Self {
      ep_map: HashMap::new(),
      tcp_port_map: HashMap::new(),
      udp_port_map: HashMap::new(),
      next_ep_id: 1,
      pipe_li: Vec::new(),
      vacant_pipe_li: Vec::new(),
      tcp_port: TCP_PORT_BASE,
      udp_port: UDP_PORT_BASE,
      uds_map: HashMap::new(),
      pipe_cap,
      udp_max_dgram: 0,
      read_gen: 0,
    }
  }

  /// Caps the size of one datagram, or removes the cap when `max` is zero.
  ///
  /// The real `net.inet.udp.maxdgram` rejects an oversized send with `EMSGSIZE`
  /// before the datagram reaches the peer; tests use the same behaviour to make
  /// a size negotiation converge.
  pub(crate) fn set_udp_max_dgram(&mut self, max: usize) {
    self.udp_max_dgram = max;
  }

  /// Number of endpoints currently registered in the fabric.
  pub(crate) fn live_ep_cnt(&self) -> usize {
    self.ep_map.len()
  }

  /// Creates one endpoint and returns its identifier.
  pub(crate) fn open_ep(&mut self, domain: Domain, ty: SockType, cfg: SockCfg) -> u64 {
    let ep_id = self.next_ep_id;
    self.next_ep_id = self.next_ep_id.wrapping_add(1);
    let kind = match ty {
      SockType::Stream => EpKind::Stream(StreamEnd::new()),
      SockType::Dgram => EpKind::Udp(MockUdpState::new()),
    };
    self.ep_map.insert(
      ep_id,
      MockEp {
        domain,
        ty,
        cfg,
        ext_opt: MockSockExtOpt::default(),
        local_addr: None,
        peer_addr: None,
        kind,
      },
    );
    ep_id
  }

  /// Creates the private poller endpoint whose readiness tracks fabric changes.
  #[cfg(feature = "idle")]
  pub(crate) fn open_poll_ep(&mut self) -> u64 {
    let ep_id = self.next_ep_id;
    self.next_ep_id = self.next_ep_id.wrapping_add(1);
    self.ep_map.insert(
      ep_id,
      MockEp {
        domain: Domain::V4,
        ty: SockType::Stream,
        cfg: SockCfg::new(),
        ext_opt: MockSockExtOpt::default(),
        local_addr: None,
        peer_addr: None,
        kind: EpKind::Poll {
          seen_gen: self.read_gen,
        },
      },
    );
    ep_id
  }

  /// Domain of `ep_id`, falling back to IPv4 for an unknown handle.
  #[cfg(feature = "idle")]
  pub(crate) fn ep_domain(&self, ep_id: u64) -> Domain {
    self.ep_map.get(&ep_id).map_or(Domain::V4, |ep| ep.domain)
  }

  /// Marks one fabric observation; poller endpoints compare it with their own.
  pub(crate) fn bump_read_gen(&mut self) {
    self.read_gen = self.read_gen.wrapping_add(1);
  }

  /// Clears the poller's cached readiness and reports whether it changed.
  #[cfg(feature = "idle")]
  pub(crate) fn poll_clear(&mut self, ep_id: u64) -> bool {
    let Some(EpKind::Poll { seen_gen }) = self.ep_map.get_mut(&ep_id).map(|ep| &mut ep.kind) else {
      return false;
    };
    let changed = *seen_gen != self.read_gen;
    *seen_gen = self.read_gen;
    changed
  }

  /// Transport kind and configuration of an endpoint.
  pub(crate) fn ep_spec(&self, ep_id: u64) -> IoResult<(Domain, SockType, SockCfg)> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    Ok((ep.domain, ep.ty, ep.cfg))
  }

  /// Releases an endpoint, its queued accept backlog and its peer link.
  ///
  /// Returns how many unconsumed passed handles were dropped from closed pipes
  /// so extended chaos counters remain exact.
  pub(crate) fn close_ep_reclaim(&mut self, ep_id: u64) -> (bool, usize) {
    let Some(ep) = self.ep_map.remove(&ep_id) else {
      return (false, 0);
    };
    match &ep.kind {
      EpKind::Stream(_) => {
        if let Some(addr) = ep.local_addr {
          port_remove(&mut self.tcp_port_map, ep_id, addr);
        }
      }
      EpKind::Udp(udp) => {
        if let Some(addr) = udp.local_addr {
          port_remove(&mut self.udp_port_map, ep_id, addr);
        }
      }
      #[cfg(feature = "idle")]
      EpKind::Poll { .. } => {}
    }
    let EpKind::Stream(mut end) = ep.kind else {
      return (true, 0);
    };
    if let Some(path) = end.uds_path.take() {
      self.uds_map.remove(&path);
    }
    // A listener queues server endpoints that were never accepted. They are
    // reachable only through this queue, so close them with it or their pipes
    // stay live forever. Recursion ends at a server, whose queue is always
    // empty.
    let mut reclaimed = 0usize;
    while let Some(server) = end.accept_sq.pop_front() {
      reclaimed += self.close_ep_reclaim(server).1;
    }
    let Some(pid) = end.pipe else {
      return (true, reclaimed);
    };
    let side = usize::from(end.side);
    let pipe = &mut self.pipe_li[pid];
    pipe.live[side] = false;
    pipe.read_open[side] = false;
    pipe.write_open[side] = false;
    for pkt in pipe.pass_queue[1 - side].drain(..) {
      reclaimed += pkt.handle_li.len();
    }
    if !pipe.live[0] && !pipe.live[1] {
      for pkt in pipe.pass_queue[side].drain(..) {
        reclaimed += pkt.handle_li.len();
      }
      self.vacant_pipe_li.push(pid);
    }
    (true, reclaimed)
  }

  /// Releases an endpoint and notifies its peer.
  pub(crate) fn close_ep(&mut self, ep_id: u64) -> bool {
    self.close_ep_reclaim(ep_id).0
  }

  /// Creates an empty pipe, reusing a released slot when possible.
  fn new_pipe(&mut self) -> usize {
    match self.vacant_pipe_li.pop() {
      Some(pid) => {
        self.pipe_li[pid] = StreamPipe::new();
        pid
      }
      None => {
        self.pipe_li.push(StreamPipe::new());
        self.pipe_li.len() - 1
      }
    }
  }

  /// Whether a stream address is already bound without address reuse.
  fn addr_taken(&self, addr: SocketAddr, cfg: SockCfg) -> bool {
    let Some(li) = self.tcp_port_map.get(&port_key(addr)) else {
      return false;
    };
    li.iter().any(|&id| {
      let ep = &self.ep_map[&id];
      ep.local_addr.is_some_and(|bound| addr_overlap(bound, addr))
        && !(cfg.reuse_addr && ep.cfg.reuse_addr)
    })
  }

  /// Picks a free loopback stream address of `domain`.
  ///
  /// The ephemeral range is finite, so a full range is an explicit error
  /// instead of an address the fabric never bound.
  fn next_tcp_addr(&mut self, domain: Domain) -> IoResult<SocketAddr> {
    for _ in 0..u16::MAX {
      let port = self.tcp_port;
      self.tcp_port = if port == u16::MAX {
        TCP_PORT_BASE
      } else {
        port.wrapping_add(1)
      };
      let addr = loopback_addr(domain, port);
      if !self.tcp_port_map.contains_key(&port_key(addr)) {
        return Ok(addr);
      }
    }
    Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE))
  }

  /// Picks a free loopback datagram address of `domain`.
  ///
  /// The ephemeral range is finite, so a full range is an explicit error
  /// instead of an address the fabric never bound.
  fn next_udp_addr(&mut self, domain: Domain) -> IoResult<SocketAddr> {
    for _ in 0..u16::MAX {
      let port = self.udp_port;
      self.udp_port = if port == u16::MAX {
        UDP_PORT_BASE
      } else {
        port.wrapping_add(1)
      };
      let addr = loopback_addr(domain, port);
      if !self.udp_port_map.contains_key(&port_key(addr)) {
        return Ok(addr);
      }
    }
    Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE))
  }

  /// Records the bound address of a stream endpoint in its port bucket.
  fn bind_stream_local(&mut self, ep_id: u64, addr: SocketAddr) {
    if let Some(ep) = self.ep_map.get_mut(&ep_id) {
      ep.local_addr = Some(addr);
      port_push(&mut self.tcp_port_map, ep_id, addr);
    }
  }

  /// Records `dummy_addr()` on a UDS endpoint without inserting port `0` into `tcp_port_map`.
  fn bind_uds_local(&mut self, ep_id: u64) {
    if let Some(ep) = self.ep_map.get_mut(&ep_id) {
      ep.local_addr = Some(dummy_addr());
    }
  }

  /// Records the bound address of a datagram endpoint in its port bucket.
  fn bind_udp_local(&mut self, ep_id: u64, addr: SocketAddr) {
    if let Some(ep) = self.ep_map.get_mut(&ep_id)
      && let EpKind::Udp(udp) = &mut ep.kind
    {
      udp.local_addr = Some(addr);
      port_push(&mut self.udp_port_map, ep_id, addr);
    }
  }

  /// Finds a listening endpoint that accepts connections to `addr`.
  ///
  /// Several endpoints can match when address reuse or an unspecified bind is
  /// involved, so the smallest `ep_id` wins: bucket order must not leak into
  /// which listener accepts a connection, or repeated runs would diverge.
  fn find_listener(&self, addr: SocketAddr) -> Option<u64> {
    self
      .tcp_port_map
      .get(&port_key(addr))?
      .iter()
      .copied()
      .filter(|&id| {
        let ep = &self.ep_map[&id];
        let EpKind::Stream(end) = &ep.kind else {
          return false;
        };
        end.listener && ep.local_addr.is_some_and(|local| addr_match(local, addr))
      })
      .min()
  }

  /// Finds the datagram endpoint that receives a datagram from `src` to `dst`,
  /// smallest id first.
  ///
  /// A connected endpoint only accepts its fixed peer, mirroring the kernel's
  /// input filter: every later sender is discarded before the receive queue.
  /// Datagrams queued before `connect` stay queued and are returned by every
  /// receive entry point.
  fn find_udp(&self, src: SocketAddr, dst: SocketAddr) -> Option<u64> {
    self
      .udp_port_map
      .get(&port_key(dst))?
      .iter()
      .copied()
      .filter(|&id| {
        let EpKind::Udp(udp) = &self.ep_map[&id].kind else {
          return false;
        };
        udp.local_addr.is_some_and(|local| addr_match(local, dst))
          && udp.peer_addr.is_none_or(|peer| peer == src)
      })
      .min()
  }

  /// Links two endpoints over one fresh pipe.
  fn link_pair(&mut self, first_id: u64, second_id: u64) {
    let pid = self.new_pipe();
    let first_addr = self.ep_map.get(&first_id).and_then(|ep| ep.local_addr);
    let second_addr = self.ep_map.get(&second_id).and_then(|ep| ep.local_addr);
    if let Some(ep) = self.ep_map.get_mut(&first_id) {
      ep.peer_addr = second_addr;
      if let EpKind::Stream(end) = &mut ep.kind {
        end.pipe = Some(pid);
        end.side = 0;
      }
    }
    if let Some(ep) = self.ep_map.get_mut(&second_id) {
      ep.peer_addr = first_addr;
      if let EpKind::Stream(end) = &mut ep.kind {
        end.pipe = Some(pid);
        end.side = 1;
      }
    }
  }

  /// Sets the IPv4 hop limit of a socket endpoint.
  pub(crate) fn set_ttl(&mut self, ep_id: u64, ttl: u32) -> IoResult<()> {
    self.ext_opt_mut(ep_id)?.ip_ttl = ttl;
    Ok(())
  }

  /// Reads extended socket option state on `ep_id`.
  pub(crate) fn ext_opt(&self, ep_id: u64) -> IoResult<&MockSockExtOpt> {
    self
      .ep_map
      .get(&ep_id)
      .map(|ep| &ep.ext_opt)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))
  }

  /// Mutates extended socket option state on `ep_id`.
  pub(crate) fn ext_opt_mut(&mut self, ep_id: u64) -> IoResult<&mut MockSockExtOpt> {
    self
      .ep_map
      .get_mut(&ep_id)
      .map(|ep| &mut ep.ext_opt)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))
  }
}

mod pool;
mod sock;
mod stream;
mod udp;

pub use pool::{MockBufPool, MockManagedBuf};
pub use sock::{MockSock, MockUnboundSock};
pub(crate) use sock::{ReleaseQueue, drain_released, new_release_queue};
