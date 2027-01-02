//! Per-core authoritative DNS server built on `dns_wire`.
//!
//! Zones implement the `!Send` RPITIT [`DnsZoneSpi`] trait, keeping all state
//! local to the owning core without locks or atomic reference counting. The UDP
//! path applies a lock-free fixed-slot [`RrlTable`] response rate limiter,
//! answers `QType::Any` with minimal RFC 8482 `HINFO`, and enforces the
//! negotiated UDP payload limit via [`Message::encode_with_limit`] so oversized
//! answers set `TC=1`. When the `tcp` feature is enabled, [`DnsServer::serve_tcp`]
//! accepts length-prefixed pipelined queries on the same core.

use core::{
  fmt::Display, future::Future, hash::Hasher, marker::PhantomData, result::Result as CoreResult,
};
use std::{
  mem,
  net::{IpAddr, SocketAddr, UdpSocket as StdUdpSocket},
  time::{Duration, Instant},
};

use dns_wire::{
  CLASS_IN, EDNS_UDP_MAX, HEADER_LEN, Header, Message, QType, Question, RCode, RData,
  ResourceRecord, hinfo_rfc8482, normalize_name,
};
use hio_buf::{LocalBuf, LocalBufMut};
use hio_exec::{Either, now_instant, select, timeout, try_now_ns};
use hio_net::NetCore;
use hio_sync::AbortToken;
use hio_trait::{NS_PER_SEC, NetStdDriver, UdpDriver};
use hio_udp::UdpSock;
use ihash::IHasher;

use crate::error::{DnsError, Result};

#[cfg(feature = "tcp")]
mod tcp;

/// Minimum UDP payload limit enforced by RFC 1035 for non-EDNS0 clients.
const MIN_UDP_PAYLOAD: u16 = 512;
/// Fixed receive buffer capacity for incoming UDP queries.
const UDP_RX_CAP: usize = 4096;
/// Default number of slots in the fixed-size response rate limit table.
const RRL_SLOT_CNT: usize = 1024;
/// Multiplier from per-tuple RRL limit to per-prefix (`/24` or `/56`) burst cap.
const RRL_PREFIX_MULT: u32 = 8;
/// Associative probe width inside each RRL slot table.
const RRL_ASSOC: usize = 4;
/// Default TTL attached to synthesized RFC 8482 `HINFO` answers.
const RFC8482_TTL: u32 = 3600;
/// Default timeout enforced on [`DnsZoneSpi::lookup`] calls.
const DEFAULT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
/// Default idle timeout for TCP connections carrying DNS frames.
const DEFAULT_TCP_IDLE_TIMEOUT: Duration = Duration::from_secs(10);
/// Default maximum concurrent DNS-over-TCP connections served per core.
const DEFAULT_MAX_TCP_CONNS: usize = 256;

/// Normalized query handed to [`DnsZoneSpi::lookup`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DnsQuery<'a> {
  /// Lower-cased domain name without trailing dot (`""` for root).
  pub name_norm: &'a str,
  /// Original question name from the wire message.
  pub qname_raw: &'a str,
  /// Parsed DNS query type.
  pub qtype: QType,
  /// Client source address.
  pub client: SocketAddr,
  /// Whether the query arrived over TCP rather than UDP.
  pub is_tcp: bool,
}

/// Answer returned by [`DnsZoneSpi::lookup`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DnsZoneReply {
  /// Response code placed in the reply header.
  pub rcode: RCode,
  /// Whether to set the authoritative answer (`AA`) flag.
  pub authoritative: bool,
  /// Answer section resource records.
  pub answer_li: Vec<ResourceRecord>,
  /// Authority section resource records.
  pub authority_li: Vec<ResourceRecord>,
  /// Additional section resource records.
  pub additional_li: Vec<ResourceRecord>,
}

impl DnsZoneReply {
  /// Builds an empty reply with `rcode` and `authoritative`.
  #[inline]
  fn empty(rcode: RCode, authoritative: bool) -> Self {
    Self {
      rcode,
      authoritative,
      answer_li: Vec::new(),
      authority_li: Vec::new(),
      additional_li: Vec::new(),
    }
  }

  /// Builds an authoritative or non-authoritative `NOERROR` reply with answers.
  #[inline]
  pub fn noerror(authoritative: bool, answer_li: Vec<ResourceRecord>) -> Self {
    Self {
      answer_li,
      ..Self::empty(RCode::NoError, authoritative)
    }
  }

  /// Builds an empty `NXDOMAIN` reply.
  #[inline]
  pub fn nxdomain(authoritative: bool) -> Self {
    Self::empty(RCode::NxDomain, authoritative)
  }

  /// Builds a `SERVFAIL` reply.
  #[inline]
  pub fn servfail() -> Self {
    Self::empty(RCode::ServFail, false)
  }
}

impl Default for DnsZoneReply {
  #[inline]
  fn default() -> Self {
    Self::noerror(true, Vec::new())
  }
}

/// Per-core `!Send` zone lookup contract implemented by authoritative servers.
pub trait DnsZoneSpi {
  /// Zone error type rendered only for failure handling.
  type Err: Display;

  /// Resolves one validated DNS query into a zone reply.
  fn lookup(&self, req: &DnsQuery<'_>)
  -> impl Future<Output = CoreResult<DnsZoneReply, Self::Err>>;
}

/// Runtime configuration for [`DnsServer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DnsServerCfg {
  /// Maximum EDNS0 UDP payload size advertised and sent by the server.
  pub max_udp_payload: u16,
  /// Per-bucket UDP response limit per second (`0` disables rate limiting).
  pub rrl_per_sec: u32,
  /// Maximum time waited for a single [`DnsZoneSpi::lookup`] call before returning `SERVFAIL`.
  pub lookup_timeout: Duration,
  /// Idle timeout enforced between framed queries on one TCP connection.
  pub tcp_idle_timeout: Duration,
  /// Maximum concurrent DNS-over-TCP connections served per core.
  pub max_tcp_conns: usize,
}

impl Default for DnsServerCfg {
  #[inline]
  fn default() -> Self {
    Self {
      max_udp_payload: EDNS_UDP_MAX,
      rrl_per_sec: 0,
      lookup_timeout: DEFAULT_LOOKUP_TIMEOUT,
      tcp_idle_timeout: DEFAULT_TCP_IDLE_TIMEOUT,
      max_tcp_conns: DEFAULT_MAX_TCP_CONNS,
    }
  }
}

/// One bucket entry in [`RrlTable`].
#[derive(Clone, Copy, Default)]
struct RrlSlot {
  key: u64,
  window_sec: u64,
  cnt: u32,
}

/// Per-core lock-free fixed-slot response rate limiter keyed by client prefix and query hash.
pub struct RrlTable {
  slot_li: Vec<RrlSlot>,
  prefix_li: Vec<RrlSlot>,
  limit_per_sec: u32,
  prefix_limit_per_sec: u32,
}

impl RrlTable {
  /// Creates a fixed-slot table enforcing `limit_per_sec` (`0` disables limiting).
  pub fn new(limit_per_sec: u32) -> Self {
    Self::with_slot_cnt(limit_per_sec, RRL_SLOT_CNT)
  }

  /// Creates a table with an explicit power-of-two slot count (minimum 1).
  pub fn with_slot_cnt(limit_per_sec: u32, slot_cnt: usize) -> Self {
    Self::with_prefix_limit(
      limit_per_sec,
      limit_per_sec.saturating_mul(RRL_PREFIX_MULT),
      slot_cnt,
    )
  }

  /// Creates a table with explicit per-tuple and per-prefix (`/24`, `/56`) limits.
  pub fn with_prefix_limit(limit_per_sec: u32, prefix_limit_per_sec: u32, slot_cnt: usize) -> Self {
    let cap = slot_cnt.max(1).next_power_of_two();
    Self {
      slot_li: vec![RrlSlot::default(); cap],
      prefix_li: vec![RrlSlot::default(); cap],
      limit_per_sec,
      prefix_limit_per_sec,
    }
  }

  /// Checks whether one UDP response may be emitted in the current one-second window.
  pub fn allow(
    &mut self,
    client: IpAddr,
    name_norm: &str,
    qtype: u16,
    rcode: u8,
    now_ns: u64,
  ) -> bool {
    if self.limit_per_sec == 0 {
      return true;
    }
    let window_sec = now_ns / NS_PER_SEC;
    let (prefix_key, tuple_key) = rrl_keys(client, name_norm, qtype, rcode);
    let (p_idx, p_hit) = probe_rrl_slot(&self.prefix_li, prefix_key, window_sec);
    if self.prefix_limit_per_sec > 0
      && p_hit
      && self.prefix_li[p_idx].cnt >= self.prefix_limit_per_sec
    {
      return false;
    }
    let (t_idx, t_hit) = probe_rrl_slot(&self.slot_li, tuple_key, window_sec);
    if t_hit && self.slot_li[t_idx].cnt >= self.limit_per_sec {
      return false;
    }
    commit_rrl_slot(&mut self.slot_li, t_idx, t_hit, tuple_key, window_sec);
    if self.prefix_limit_per_sec > 0 {
      commit_rrl_slot(&mut self.prefix_li, p_idx, p_hit, prefix_key, window_sec);
    }
    true
  }
}

/// Records an admitted response in `table[idx]`.
#[inline]
fn commit_rrl_slot(table: &mut [RrlSlot], idx: usize, hit: bool, key: u64, window_sec: u64) {
  if hit {
    table[idx].cnt += 1;
  } else {
    table[idx] = RrlSlot {
      key,
      window_sec,
      cnt: 1,
    };
  }
}

/// Probes up to [`RRL_ASSOC`] slots in `table` for `(key, window_sec)`, returning `(idx, hit)`.
fn probe_rrl_slot(table: &[RrlSlot], key: u64, window_sec: u64) -> (usize, bool) {
  let mask = table.len() - 1;
  let probe_cnt = table.len().min(RRL_ASSOC);
  let base = (key as usize) & mask;
  let mut free_idx = None;
  let mut evict_idx = base;
  let mut min_cnt = u32::MAX;
  for step in 0..probe_cnt {
    let idx = (base + step) & mask;
    let slot = table[idx];
    if slot.cnt > 0 && slot.window_sec == window_sec && slot.key == key {
      return (idx, true);
    }
    if slot.cnt == 0 || slot.window_sec != window_sec {
      if free_idx.is_none() {
        free_idx = Some(idx);
      }
    } else if slot.cnt < min_cnt {
      min_cnt = slot.cnt;
      evict_idx = idx;
    }
  }
  match free_idx {
    Some(idx) => (idx, false),
    None => (evict_idx, false),
  }
}

/// Computes `(prefix_key, tuple_key)` for RRL without heap allocation or double-hashing the IP prefix.
fn rrl_keys(client: IpAddr, name_norm: &str, qtype: u16, rcode: u8) -> (u64, u64) {
  let mut hasher = IHasher::new();
  match client {
    IpAddr::V4(v4) => {
      hasher.write_u8(4);
      hasher.write(&v4.octets()[..3]);
    }
    IpAddr::V6(v6) => {
      hasher.write_u8(6);
      hasher.write(&v6.octets()[..7]);
    }
  }
  let prefix_key = hasher.finish();
  hasher.write_u16(qtype);
  hasher.write_u8(rcode);
  hasher.write(name_norm.as_bytes());
  (prefix_key, hasher.finish())
}

/// Extracts the client-advertised EDNS0 UDP payload size, if an `OPT` record is present.
fn client_edns_udp_size(msg: &Message) -> Option<u16> {
  msg.additional_li.iter().find_map(|rr| match rr.rdata {
    RData::Opt { udp_payload, .. } => Some(udp_payload),
    _ => None,
  })
}

/// Builds a minimal error response echoing the request header ID and `RD` bit.
fn error_reply(id: u16, rd: bool, rcode: RCode, question_li: Vec<Question>) -> Message {
  let mut header = Header {
    id,
    qdcount: question_li.len() as u16,
    ..Header::default()
  };
  header.set_response(true);
  header.set_rd(rd);
  header.set_rcode(rcode);
  Message {
    header,
    question_li,
    ..Message::default()
  }
}

/// Execution context for building one DNS response.
struct ResponseCtx<'a, Z> {
  zone: &'a Z,
  cfg: DnsServerCfg,
  stop: &'a AbortToken,
  rrl: Option<&'a mut RrlTable>,
  now_ns: u64,
}

/// Handles one raw DNS request and returns `(response, udp_limit)` when a reply is due.
///
/// When `ctx.rrl` is present, the rate limit is checked before `zone.lookup`
/// runs, so a dropped query pays no zone lookup work.
async fn build_response<Z: DnsZoneSpi>(
  raw: &[u8],
  client: SocketAddr,
  is_tcp: bool,
  mut ctx: ResponseCtx<'_, Z>,
) -> Option<(Message, usize)> {
  let req = match Message::decode(raw) {
    Ok(msg) => msg,
    Err(_) => {
      let hdr = Header::decode(raw).ok()?;
      if hdr.is_response() {
        return None;
      }
      let resp = error_reply(hdr.id, hdr.is_rd(), RCode::FormErr, Vec::new());
      let limit = usize::from(MIN_UDP_PAYLOAD.min(ctx.cfg.max_udp_payload.max(HEADER_LEN as u16)));
      return Some((resp, limit));
    }
  };
  if req.header.is_response() {
    return None;
  }
  let id = req.header.id;
  let rd = req.header.is_rd();
  let client_edns = client_edns_udp_size(&req);
  let max_cfg = ctx.cfg.max_udp_payload.max(HEADER_LEN as u16);
  let udp_limit = match client_edns {
    Some(advertised) => usize::from(advertised.max(MIN_UDP_PAYLOAD).min(max_cfg)),
    None => usize::from(MIN_UDP_PAYLOAD.min(max_cfg)),
  };
  let err_resp = |rcode, q_li| Some((error_reply(id, rd, rcode, q_li), udp_limit));
  if req.header.opcode() != 0 {
    return err_resp(RCode::NotImp, Vec::new());
  }
  if req.question_li.len() != 1 {
    return err_resp(RCode::FormErr, Vec::new());
  }
  let question = req.question_li[0].clone();
  if question.qclass != CLASS_IN {
    return err_resp(RCode::Refused, vec![question]);
  }
  let Ok(name_norm) = normalize_name(&question.name) else {
    return err_resp(RCode::FormErr, vec![question]);
  };
  let qtype_raw = question.qtype;
  if let Some(table) = ctx.rrl.as_mut()
    && !table.allow(
      client.ip(),
      &name_norm,
      qtype_raw,
      RCode::NoError.code(),
      ctx.now_ns,
    )
  {
    return None;
  }
  let zone_reply = if qtype_raw == QType::Any.code() {
    // RFC 8482: answer ANY queries with a minimal synthesized HINFO record.
    DnsZoneReply::noerror(
      true,
      vec![ResourceRecord {
        name: question.name.clone(),
        rclass: CLASS_IN,
        ttl: RFC8482_TTL,
        rdata: hinfo_rfc8482(),
      }],
    )
  } else if let Some(qtype) = QType::from_code(qtype_raw) {
    if ctx.stop.is_aborted() {
      return None;
    }
    let query = DnsQuery {
      name_norm: &name_norm,
      qname_raw: &question.name,
      qtype,
      client,
      is_tcp,
    };
    match select(
      ctx.stop.aborted(),
      timeout(ctx.cfg.lookup_timeout, ctx.zone.lookup(&query)),
    )
    .await
    {
      Either::Left(()) => return None,
      Either::Right(Ok(Ok(reply))) => reply,
      Either::Right(Ok(Err(_)) | Err(_)) => DnsZoneReply::servfail(),
    }
  } else {
    return Some((
      error_reply(id, rd, RCode::NotImp, vec![question]),
      udp_limit,
    ));
  };
  let mut additional_li = zone_reply.additional_li;
  if client_edns.is_some() {
    additional_li.push(ResourceRecord::opt(max_cfg, 0, Vec::new()));
  }
  let mut resp = error_reply(id, rd, zone_reply.rcode, vec![question]);
  resp.header.set_aa(zone_reply.authoritative);
  resp.answer_li = zone_reply.answer_li;
  resp.authority_li = zone_reply.authority_li;
  resp.additional_li = additional_li;
  Some((resp, udp_limit))
}

/// Authoritative DNS server loops running on a single core.
pub struct DnsServer<D, Z>(PhantomData<(*const D, *const Z)>);

impl<D: UdpDriver, Z: DnsZoneSpi> DnsServer<D, Z> {
  /// Adopts a pre-bound standard UDP socket (such as a systemd port-53 descriptor).
  ///
  /// # Errors
  ///
  /// Propagates the backend adoption failure as [`DnsError::Io`].
  #[inline]
  pub fn from_std_udp(core: NetCore<D>, sock: StdUdpSocket) -> Result<UdpSock<D>>
  where
    D: NetStdDriver,
  {
    UdpSock::from_std(core, sock).map_err(DnsError::from)
  }

  /// Serves DNS queries over `sock` until `stop` is triggered.
  ///
  /// Queries for [`QType::Any`] receive minimal RFC 8482 `HINFO` answers.
  /// Replies exceeding the negotiated UDP payload limit are truncated cleanly
  /// with `TC=1` via [`Message::encode_with_limit`], and RRL drops excess UDP
  /// responses when `cfg.rrl_per_sec > 0`.
  ///
  /// # Errors
  ///
  /// Propagates fatal socket receive errors as [`DnsError::Io`].
  pub async fn serve_udp(
    sock: UdpSock<D>,
    zone: &Z,
    cfg: DnsServerCfg,
    stop: &AbortToken,
  ) -> Result<()> {
    let rx_cap = UDP_RX_CAP.max(usize::from(cfg.max_udp_payload));
    let mut rx = LocalBufMut::with_cap(rx_cap);
    let mut tx = LocalBufMut::with_cap(rx_cap);
    let mut rrl = RrlTable::new(cfg.rrl_per_sec);
    let mut fallback_origin: Option<Instant> = None;
    let mut wire = Vec::with_capacity(usize::from(cfg.max_udp_payload).max(UDP_RX_CAP));
    loop {
      if stop.is_aborted() {
        return Ok(());
      }
      rx.clear();
      let (n, client) = match select(stop.aborted(), sock.recv_from(mem::take(&mut rx))).await {
        Either::Left(_) => return Ok(()),
        Either::Right((res, back)) => {
          rx = back;
          res?
        }
      };
      let now_ns = if cfg.rrl_per_sec > 0 {
        match try_now_ns() {
          Ok(ns) => ns,
          Err(_) => {
            let origin = *fallback_origin.get_or_insert_with(now_instant);
            now_instant()
              .saturating_duration_since(origin)
              .as_nanos()
              .min(u128::from(u64::MAX)) as u64
          }
        }
      } else {
        0
      };
      let rrl_opt = (cfg.rrl_per_sec > 0).then_some(&mut rrl);
      let raw = &rx.as_slice()[..n];
      let Some((resp, udp_limit)) = build_response(
        raw,
        client,
        false,
        ResponseCtx {
          zone,
          cfg,
          stop,
          rrl: rrl_opt,
          now_ns,
        },
      )
      .await
      else {
        continue;
      };
      if resp.encode_with_limit_into(udp_limit, &mut wire).is_err() {
        continue;
      }
      tx.clear();
      tx.put_slice(&wire);
      let pkt = mem::take(&mut tx).freeze();
      let (send_res, back) = sock.send_to(pkt, client).await;
      tx = match LocalBuf::try_into_mut(back) {
        Ok(buf) => buf,
        Err(_) => LocalBufMut::with_cap(rx_cap),
      };
      // Single-packet UDP send failures (e.g. peer unreachable, EACCES, ENOBUFS)
      // drop only this reply; listener termination is driven exclusively by recv_from.
      let _ = send_res;
    }
  }
}
