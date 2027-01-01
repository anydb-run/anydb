//! Shared test helpers for DNS resolver integration suites.

mod base;

use std::{
  net::{IpAddr, SocketAddr},
  num::NonZeroU8,
  rc::Rc,
  time::Duration,
};

pub use base::*;
use hio_dns::{AddrQType, DnsCache, DnsCfg, EDNS_OPT_LEN, Resolver};
use hio_mock::MockDriver;
use hio_net::NetCore;

pub const TEST_TTL: u32 = 60;
pub const QNAME: &str = "example.com";

pub fn reply_flag(truncated: bool, rcode: u8) -> u16 {
  let base = 0x8000 | 0x0100 | 0x0080 | u16::from(rcode & 0x0F);
  if truncated { base | 0x0200 } else { base }
}

pub fn reply_pkt(query: &[u8], ip: IpAddr, ttl: u32, truncated: bool, rcode: u8) -> Vec<u8> {
  let question = &query[..query.len() - EDNS_OPT_LEN];
  let mut out = question.to_vec();
  let flag = reply_flag(truncated, rcode);
  out[2..4].copy_from_slice(&flag.to_be_bytes());
  out[6..8].copy_from_slice(&0u16.to_be_bytes());
  out[8..12].fill(0);
  if truncated || rcode != 0 {
    return out;
  }
  let qtype_off = question.len() - 4;
  let qtype = u16::from_be_bytes([question[qtype_off], question[qtype_off + 1]]);
  out[6..8].copy_from_slice(&1u16.to_be_bytes());
  out.extend_from_slice(&[0xC0, 0x0C]);
  out.extend_from_slice(&qtype.to_be_bytes());
  out.extend_from_slice(&1u16.to_be_bytes());
  out.extend_from_slice(&ttl.to_be_bytes());
  match ip {
    IpAddr::V4(v4) => {
      out.extend_from_slice(&4u16.to_be_bytes());
      out.extend_from_slice(&v4.octets());
    }
    IpAddr::V6(v6) => {
      out.extend_from_slice(&16u16.to_be_bytes());
      out.extend_from_slice(&v6.octets());
    }
  }
  out
}

pub fn push_question(pkt: &mut Vec<u8>, name: &str, qtype: AddrQType) {
  for label in name.split('.') {
    pkt.push(label.len() as u8);
    pkt.extend_from_slice(label.as_bytes());
  }
  pkt.push(0);
  pkt.extend_from_slice(&qtype.code().to_be_bytes());
  pkt.extend_from_slice(&1u16.to_be_bytes());
}

pub fn resolver_at(
  core: &NetCore<MockDriver>,
  driver: &Rc<MockDriver>,
  nameserver: SocketAddr,
  cache_entry: usize,
) -> Resolver<MockDriver, MockDriver> {
  let cfg = DnsCfg::new()
    .with_nameserver_li(vec![nameserver])
    .with_timeout(Duration::from_secs(5))
    .with_attempt_cnt(NonZeroU8::new(1).unwrap());
  Resolver::with_cache(
    core.clone(),
    cfg,
    DnsCache::with_clock(cache_entry, Rc::clone(driver)),
  )
}
