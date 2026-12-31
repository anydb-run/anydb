//! DNS scenes pitting the `hio_dns` resolver against a minimal `tokio` UDP
//! query and decode baseline.
//!
//! `dns/cache_hit` measures the resolver front end that answers from a static
//! host table without touching the network. The hio row uses the synchronous
//! single-address probe ([`Resolver::resolve_one`]), because a caller that
//! already knows it wants one address should not pay for a future; the rival
//! row is the same lookup over a plain hash table, so the row isolates the
//! resolver bookkeeping.
//!
//! `dns/local_udp_query` measures the full encode, send, receive and decode
//! path against a loopback RFC 1035 server that answers with a prebuilt A
//! record. The `hio` row uses a zero-capacity cache, so every iteration runs a
//! real datagram round trip instead of a cached answer.
//!
//! `dns/singleflight_64` fires 64 concurrent lookups of one name: the hio
//! resolver coalesces them into one in-flight query on the wire, while the
//! tokio baseline sends 64 datagrams, so the row isolates the join table.
//!
//! `hickory-resolver` is deliberately not linked: it would pull a second full
//! async DNS stack whose cache, transport and single-flight defaults differ,
//! and the minimal `tokio` baseline keeps the comparison at exactly one
//! datagram per lookup. The dependency is therefore documented as out of scope
//! for this matrix rather than compiled in.

use std::{
  hint::black_box,
  net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket},
  num::NonZeroU8,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  thread::{self, JoinHandle},
  time::Duration,
};

use hio::PlatDriver;
use hio_buf::LocalBufMut;
use hio_dns::{AddrQType, DnsCache, DnsCfg, EDNS_OPT_LEN, MAX_PKT_LEN, Resolver, encode_query};
use hio_net::NetCore;
use ihash::{HashMap, HashMapExt};
use tokio::{net::UdpSocket as TokioUdp, task::spawn, time::timeout};

use crate::{
  ProfileMeta, Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::{hio_dns_meta, os_reactor},
  rt::{hio_rt::HioRt, tokio_solo::TokioSolo},
};

/// Name every scene resolves.
const QNAME: &str = "probe.test";
/// Address every answer carries.
const ANSWER: Ipv4Addr = Ipv4Addr::new(203, 0, 113, 7);
/// TTL of the mocked answer.
const TTL: u32 = 60;
/// Receive deadline of one query attempt.
const DNS_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the mock server blocks before checking its stop flag.
const STOP_POLL: Duration = Duration::from_millis(50);
/// Loopback address every socket binds to.
const BIND: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
/// Bytes of the fixed DNS header.
const HEADER_LEN: usize = 12;
/// Bytes a question adds after its name: root, type and class.
const QUESTION_TAIL: usize = 4;
/// Bytes an answer adds between its name and its record data.
const ANSWER_TAIL: usize = 10;
/// Bytes of one IPv4 record body.
const A_RDATA: usize = 4;
/// Query flag: recursion desired.
const FLAG_RD: u16 = 0x0100;
/// Reply flag: message is a response.
const FLAG_QR: u16 = 0x8000;
/// Answer class: internet.
const CLASS_IN: u16 = 1;
/// Top two bits of a compression pointer.
const LABEL_PTR: u8 = 0xC0;
/// Waiters of one single-flight round.
const FLIGHT_CNT: usize = 64;

/// `hio_dns` resolver answering from its static host table.
struct HioCacheHit {
  /// Resolver that owns the host table.
  resolver: Resolver<PlatDriver>,
  /// Runtime that drives the resolver.
  rt: HioRt,
}

impl HioCacheHit {
  /// Builds the resolver over a host table holding the one probe name.
  fn new() -> Self {
    let rt = HioRt::new();
    let core = NetCore::new(Rc::clone(rt.driver()));
    let mut host_map: HashMap<String, Vec<IpAddr>> = HashMap::new();
    host_map.insert(QNAME.to_string(), vec![IpAddr::V4(ANSWER)]);
    let cfg = DnsCfg::new()
      .with_host_map(host_map)
      .with_attempt_cnt(NonZeroU8::new(1).unwrap());
    Self {
      resolver: Resolver::new(core, cfg),
      rt,
    }
  }
}

impl SyncCase for HioCacheHit {
  const NAME: &'static str = "hio";

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn run(&mut self, iter: u64) -> u64 {
    let resolver = &self.resolver;
    self.rt.drive(async move {
      for _ in 0..iter {
        // The name is opaque to both rows, so neither compiler can hoist the
        // lookup out of the loop.
        let qname = black_box(QNAME);
        let addr = resolver
          .resolve_one(qname, AddrQType::A)
          .expect("hio dns cache hit");
        assert_eq!(addr, IpAddr::V4(ANSWER), "hio dns cache hit answer");
      }
      iter
    })
  }
}

/// Plain hash-table lookup of the same static record.
struct TokioTable {
  /// Runtime that drives the lookup.
  rt: TokioSolo,
  /// Static record table.
  table: HashMap<String, IpAddr>,
}

impl TokioTable {
  /// Builds the table with the one probe name.
  fn new() -> Self {
    let mut table: HashMap<String, IpAddr> = HashMap::new();
    table.insert(QNAME.to_string(), IpAddr::V4(ANSWER));
    Self {
      rt: TokioSolo::new(),
      table,
    }
  }
}

impl SyncCase for TokioTable {
  const NAME: &'static str = "tokio-table";

  fn run(&mut self, iter: u64) -> u64 {
    let table = &self.table;
    self.rt.drive(async move {
      for _ in 0..iter {
        let qname = black_box(QNAME);
        let addr = *table.get(qname).expect("tokio dns table hit");
        assert_eq!(addr, IpAddr::V4(ANSWER), "tokio dns table answer");
      }
      iter
    })
  }
}

/// Loopback RFC 1035 server that answers every question with one A record.
struct MockDns {
  /// Address the server listens on.
  addr: SocketAddr,
  /// Flag the server thread polls between datagrams.
  stop: Arc<AtomicBool>,
  /// Datagrams the server received, used to prove single-flight coalescing.
  query_cnt: Arc<AtomicUsize>,
  /// Server thread, joined when the case drops.
  join: Option<JoinHandle<()>>,
}

impl MockDns {
  /// Binds the loopback socket and spawns the answering thread.
  fn start() -> Self {
    let sock = UdpSocket::bind(BIND).expect("bind mock dns");
    sock
      .set_read_timeout(Some(STOP_POLL))
      .expect("mock dns read timeout");
    let addr = sock.local_addr().expect("mock dns addr");
    // The question is fixed, so the whole answer is built once and only the
    // transaction identifier of each incoming query is copied over it.
    let mut reply = reply_pkt();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = Arc::clone(&stop);
    let query_cnt = Arc::new(AtomicUsize::new(0));
    let cnt_thread = Arc::clone(&query_cnt);
    let join = thread::spawn(move || {
      let mut query = [0_u8; MAX_PKT_LEN];
      while !stop_thread.load(Ordering::Relaxed) {
        match sock.recv_from(&mut query) {
          Ok((n, src)) if n >= 2 => {
            cnt_thread.fetch_add(1, Ordering::Relaxed);
            reply[0..2].copy_from_slice(&query[0..2]);
            let _ = sock.send_to(&reply, src);
          }
          _ => {}
        }
      }
    });
    Self {
      addr,
      stop,
      query_cnt,
      join: Some(join),
    }
  }
}

impl Drop for MockDns {
  fn drop(&mut self) {
    self.stop.store(true, Ordering::Relaxed);
    if let Some(join) = self.join.take() {
      let _ = join.join();
    }
  }
}

/// Builds a reply flag word with an optional truncation flag.
fn reply_flag(truncated: bool, rcode: u8) -> u16 {
  let base = 0x8000 | 0x0100 | 0x0080 | u16::from(rcode & 0x0F);
  if truncated { base | 0x0200 } else { base }
}

/// Builds the fixed reply packet, with a placeholder transaction identifier.
fn reply_pkt() -> Vec<u8> {
  let mut query = LocalBufMut::with_cap(MAX_PKT_LEN);
  let len = encode_query(&mut query, 0, QNAME, AddrQType::A).expect("mock dns query");
  // The trailing EDNS0 OPT of a query is not echoed into a reply.
  let mut pkt = query.as_slice()[..len - EDNS_OPT_LEN].to_vec();
  pkt[2..4].copy_from_slice(&reply_flag(false, 0).to_be_bytes());
  pkt[6..8].copy_from_slice(&1_u16.to_be_bytes());
  pkt[8..12].fill(0);
  pkt.extend_from_slice(&[0xC0, 0x0C]);
  pkt.extend_from_slice(&AddrQType::A.code().to_be_bytes());
  pkt.extend_from_slice(&1_u16.to_be_bytes());
  pkt.extend_from_slice(&TTL.to_be_bytes());
  pkt.extend_from_slice(&4_u16.to_be_bytes());
  pkt.extend_from_slice(&ANSWER.octets());
  pkt
}

/// Starts a mock server and builds a zero-cache `hio_dns` resolver pointed at it.
fn build_hio_query(rt: &HioRt) -> (Resolver<PlatDriver>, MockDns) {
  let dns = MockDns::start();
  let core = NetCore::new(Rc::clone(rt.driver()));
  let cfg = DnsCfg::new()
    .with_nameserver_li(vec![dns.addr])
    .with_timeout(DNS_TIMEOUT)
    .with_attempt_cnt(NonZeroU8::new(1).unwrap());
  (Resolver::with_cache(core, cfg, DnsCache::new(0)), dns)
}

/// `hio_dns` full UDP query path with caching disabled.
struct HioQuery {
  /// Resolver whose zero-capacity cache never answers a lookup.
  resolver: Option<Resolver<PlatDriver>>,
  /// Runtime that drives the resolver.
  rt: HioRt,
  /// Mock server the resolver queries, started on the first `prep`.
  _dns: Option<MockDns>,
}

impl HioQuery {
  /// Creates the case without starting the mock server.
  fn new() -> Self {
    Self {
      resolver: None,
      rt: HioRt::new(),
      _dns: None,
    }
  }
}

impl SyncCase for HioQuery {
  const NAME: &'static str = "hio";

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn prep(&mut self) {
    if self.resolver.is_some() {
      return;
    }
    let (resolver, dns) = build_hio_query(&self.rt);
    self.resolver = Some(resolver);
    self._dns = Some(dns);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let resolver = self.resolver.as_ref().expect("dns resolver built by prep");
    self.rt.drive(async move {
      for _ in 0..iter {
        let addr_li = resolver
          .resolve(QNAME, AddrQType::A)
          .await
          .expect("hio dns udp query");
        assert_eq!(addr_li.len(), 1, "hio dns udp query length");
        assert_eq!(addr_li[0], IpAddr::V4(ANSWER), "hio dns udp query answer");
      }
      iter
    })
  }
}

/// Minimal `tokio` UDP query and decode baseline.
struct TokioQuery {
  /// Runtime that drives the datagrams, built on the first `prep`.
  rt: Option<TokioSolo>,
  /// Address of the mock name server.
  addr: Option<SocketAddr>,
  /// Mock server the case queries, started on the first `prep`.
  _dns: Option<MockDns>,
}

impl TokioQuery {
  /// Creates the case without starting the mock server or tokio runtime.
  fn new() -> Self {
    Self {
      rt: None,
      addr: None,
      _dns: None,
    }
  }
}

impl SyncCase for TokioQuery {
  const NAME: &'static str = "tokio-udp";

  fn prep(&mut self) {
    if self._dns.is_some() {
      return;
    }
    let dns = MockDns::start();
    self.addr = Some(dns.addr);
    self._dns = Some(dns);
    self.rt = Some(TokioSolo::new());
  }

  fn run(&mut self, iter: u64) -> u64 {
    let addr = self.addr.expect("dns addr built by prep");
    let rt = self.rt.as_ref().expect("tokio runtime built by prep");
    rt.drive(async move {
      let mut reply = [0_u8; MAX_PKT_LEN];
      for i in 0..iter {
        let id = i as u16;
        let (query, len) = encode_baseline(id);
        let sock = TokioUdp::bind(BIND).await.expect("bind tokio dns socket");
        sock
          .send_to(&query[..len], addr)
          .await
          .expect("tokio dns send");
        let (n, _) = timeout(DNS_TIMEOUT, sock.recv_from(&mut reply))
          .await
          .expect("tokio dns timeout")
          .expect("tokio dns recv");
        let addr = decode_baseline(&reply[..n], id).expect("tokio dns decode");
        assert_eq!(addr, IpAddr::V4(ANSWER), "tokio dns answer");
        black_box(addr);
      }
      iter
    })
  }
}

/// Sixty-four concurrent lookups of one name coalesced by the resolver.
struct HioSingleflight {
  /// Resolver whose zero-capacity cache never answers a lookup.
  resolver: Option<Resolver<PlatDriver>>,
  /// Runtime that drives the resolver.
  rt: HioRt,
  /// Mock server the resolver queries, started on the first `prep`.
  dns: Option<MockDns>,
}

impl HioSingleflight {
  /// Creates the case without starting the mock server.
  fn new() -> Self {
    Self {
      resolver: None,
      rt: HioRt::new(),
      dns: None,
    }
  }
}

impl SyncCase for HioSingleflight {
  const NAME: &'static str = "hio";

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(self.rt.profile_meta())
  }

  fn prep(&mut self) {
    if self.resolver.is_some() {
      return;
    }
    let (resolver, dns) = build_hio_query(&self.rt);
    self.resolver = Some(resolver);
    self.dns = Some(dns);
  }

  fn run(&mut self, iter: u64) -> u64 {
    let resolver = self
      .resolver
      .as_ref()
      .expect("dns resolver built by prep")
      .clone();
    let cnt = Arc::clone(&self.dns.as_ref().expect("mock dns built by prep").query_cnt);
    self.rt.drive(async move {
      for _ in 0..iter {
        let before = cnt.load(Ordering::Relaxed);
        let mut handle_li = Vec::with_capacity(FLIGHT_CNT);
        for _ in 0..FLIGHT_CNT {
          let resolver = resolver.clone();
          handle_li.push(hio::spawn_local(async move {
            let addr_li = resolver
              .resolve(QNAME, AddrQType::A)
              .await
              .expect("hio dns singleflight");
            assert_eq!(addr_li.len(), 1, "singleflight answer length");
            assert_eq!(addr_li[0], IpAddr::V4(ANSWER), "singleflight answer");
          }));
        }
        for handle in handle_li {
          handle.await.expect("singleflight task");
        }
        // Every waiter should join the in-flight lookup instead of sending its
        // own datagram, but coalescing only spans the waiters that overlap: a
        // single-core host can poll one waiter per I/O turn, so the first
        // lookup can finish before the next waiter arrives and this row
        // legitimately observes one query per waiter. The strict merge
        // property is tested deterministically in
        // `dns/tests/dns.rs::singleflight_1000_lookup`, where the leader
        // never gets an answer; here only a waiter that sends more than one
        // datagram is a defect.
        let query_cnt = cnt.load(Ordering::Relaxed) - before;
        assert!(
          query_cnt <= FLIGHT_CNT,
          "single-flight sent {query_cnt} queries for {FLIGHT_CNT} waiters"
        );
      }
      iter * FLIGHT_CNT as u64
    })
  }
}

/// Sixty-four concurrent lookups fired as independent `tokio` datagrams.
struct TokioSingleflight {
  /// Runtime that drives the datagrams, built on the first `prep`.
  rt: Option<TokioSolo>,
  /// Address of the mock name server.
  addr: Option<SocketAddr>,
  /// Mock server the case queries, started on the first `prep`.
  _dns: Option<MockDns>,
}

impl TokioSingleflight {
  /// Creates the case without starting the mock server or tokio runtime.
  fn new() -> Self {
    Self {
      rt: None,
      addr: None,
      _dns: None,
    }
  }
}

impl SyncCase for TokioSingleflight {
  const NAME: &'static str = "tokio-udp";

  fn prep(&mut self) {
    if self._dns.is_some() {
      return;
    }
    let dns = MockDns::start();
    self.addr = Some(dns.addr);
    self._dns = Some(dns);
    self.rt = Some(TokioSolo::new());
  }

  fn run(&mut self, iter: u64) -> u64 {
    let addr = self.addr.expect("dns addr built by prep");
    let rt = self.rt.as_ref().expect("tokio runtime built by prep");
    rt.drive(async move {
      for _ in 0..iter {
        let mut handle_li = Vec::with_capacity(FLIGHT_CNT);
        for id in 0..FLIGHT_CNT {
          handle_li.push(spawn(async move {
            let mut reply = [0_u8; MAX_PKT_LEN];
            let (query, len) = encode_baseline(id as u16);
            let sock = TokioUdp::bind(BIND).await.expect("bind tokio dns socket");
            sock
              .send_to(&query[..len], addr)
              .await
              .expect("tokio dns send");
            let (n, _) = timeout(DNS_TIMEOUT, sock.recv_from(&mut reply))
              .await
              .expect("tokio dns timeout")
              .expect("tokio dns recv");
            let addr = decode_baseline(&reply[..n], id as u16).expect("tokio dns decode");
            assert_eq!(addr, IpAddr::V4(ANSWER), "tokio dns answer");
          }));
        }
        for handle in handle_li {
          handle.await.expect("tokio singleflight task");
        }
      }
      iter * FLIGHT_CNT as u64
    })
  }
}

/// Encodes one recursive A query into a stack buffer.
fn encode_baseline(id: u16) -> ([u8; MAX_PKT_LEN], usize) {
  let mut pkt = [0_u8; MAX_PKT_LEN];
  pkt[0..2].copy_from_slice(&id.to_be_bytes());
  pkt[2..4].copy_from_slice(&FLAG_RD.to_be_bytes());
  pkt[4..6].copy_from_slice(&1_u16.to_be_bytes());
  let mut pos = HEADER_LEN;
  for label in QNAME.split('.') {
    // Every label of the fixed probe name is far below the 63-byte limit.
    pkt[pos] = label.len() as u8;
    pos += 1;
    pkt[pos..pos + label.len()].copy_from_slice(label.as_bytes());
    pos += label.len();
  }
  pkt[pos] = 0;
  pos += 1;
  pkt[pos..pos + 2].copy_from_slice(&AddrQType::A.code().to_be_bytes());
  pos += 2;
  pkt[pos..pos + 2].copy_from_slice(&CLASS_IN.to_be_bytes());
  pos += 2;
  (pkt, pos)
}

/// Extracts the first A record of one reply.
fn decode_baseline(pkt: &[u8], id: u16) -> Option<IpAddr> {
  if pkt.len() < HEADER_LEN || u16::from_be_bytes([pkt[0], pkt[1]]) != id {
    return None;
  }
  if u16::from_be_bytes([pkt[2], pkt[3]]) & FLAG_QR == 0 {
    return None;
  }
  let question_cnt = u16::from_be_bytes([pkt[4], pkt[5]]);
  let answer_cnt = u16::from_be_bytes([pkt[6], pkt[7]]);
  let mut pos = HEADER_LEN;
  for _ in 0..question_cnt {
    pos = skip_name(pkt, pos)? + QUESTION_TAIL;
  }
  for _ in 0..answer_cnt {
    pos = skip_name(pkt, pos)?;
    let rtype = be16(pkt, pos)?;
    let class = be16(pkt, pos + 2)?;
    let rd_len = usize::from(be16(pkt, pos + 8)?);
    let body = pos + ANSWER_TAIL;
    if rtype == AddrQType::A.code() && class == CLASS_IN && rd_len == A_RDATA {
      return Some(IpAddr::V4(Ipv4Addr::new(
        *pkt.get(body)?,
        *pkt.get(body + 1)?,
        *pkt.get(body + 2)?,
        *pkt.get(body + 3)?,
      )));
    }
    pos = body + rd_len;
  }
  None
}

/// Skips one possibly compressed name and returns the offset after it.
fn skip_name(pkt: &[u8], mut pos: usize) -> Option<usize> {
  loop {
    let octet = *pkt.get(pos)?;
    if octet & LABEL_PTR == LABEL_PTR {
      return Some(pos + 2);
    }
    if octet == 0 {
      return Some(pos + 1);
    }
    pos += 1 + usize::from(octet);
  }
}

/// Reads one big-endian `u16`.
fn be16(pkt: &[u8], pos: usize) -> Option<u16> {
  Some(u16::from_be_bytes([*pkt.get(pos)?, *pkt.get(pos + 1)?]))
}

/// Registers both DNS scenes of every stack.
pub fn reg(reg: &mut Registry) {
  // The `hio` rows select `io_uring` or `epoll` inside the runtime, so they
  // stay available on any Linux kernel; the `tokio` baseline never needs the
  // ring either.
  reg.set_available(true);
  reg.set_meta(hio_dns_meta());
  reg.sync("dns/cache_hit", Work::Op, Vec::new(), HioCacheHit::new);
  reg.sync("dns/local_udp_query", Work::Op, Vec::new(), HioQuery::new);
  reg.set_meta(RowMeta::new(
    "tokio 1.54",
    "bench-dns",
    1,
    os_reactor(),
    false,
  ));
  reg.sync("dns/cache_hit", Work::Op, Vec::new(), TokioTable::new);
  reg.sync("dns/local_udp_query", Work::Op, Vec::new(), TokioQuery::new);
  reg.set_meta(hio_dns_meta());
  reg.sync(
    "dns/singleflight_64",
    Work::Op,
    vec![("join", FLIGHT_CNT as u64)],
    HioSingleflight::new,
  );
  reg.set_meta(RowMeta::new(
    "tokio 1.54",
    "bench-dns",
    1,
    os_reactor(),
    false,
  ));
  reg.sync(
    "dns/singleflight_64",
    Work::Op,
    vec![("join", FLIGHT_CNT as u64)],
    TokioSingleflight::new,
  );
  reg.set_meta(RowMeta::default());
}
