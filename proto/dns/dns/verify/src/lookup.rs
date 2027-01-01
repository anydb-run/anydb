//! Direct DNS lookup abstraction with the production `hio_dns::DnsClient` adapter.

use core::{cell::Cell, future::Future, net::Ipv6Addr};
use std::{net::SocketAddr, rc::Rc, time::Duration};

use hio_dns::{
  ClientQuery, DnsClient, DnsError, QueryMode,
  dns_wire::{QType, RCode, RData},
};
use hio_trait::UdpDriver;

/// Asynchronous DNS record lookup used by the verification pipeline.
pub trait LookupSpi {
  /// Clears any latched transient DNS failure flag before starting a domain verification pass.
  fn clear_transient_err(&self) {}
  /// Returns `true` and resets the flag if any probe hit a transient failure
  /// (`Timeout`, `SERVFAIL`, `REFUSED`, or socket I/O error) rather than authoritative data.
  fn take_transient_err(&self) -> bool {
    false
  }
  /// Returns all TXT record strings for `name`.
  fn txt(&self, name: &str) -> impl Future<Output = Vec<String>>;
  /// Returns the first CNAME target for `name`.
  fn cname(&self, name: &str) -> impl Future<Output = Option<String>>;
  /// Returns all MX exchange host names for `name`.
  fn mx(&self, name: &str) -> impl Future<Output = Vec<String>>;
  /// Returns all AAAA addresses for `name`.
  fn aaaa(&self, name: &str) -> impl Future<Output = Vec<Ipv6Addr>>;
  /// Returns all PTR target names for `name`.
  fn ptr(&self, name: &str) -> impl Future<Output = Vec<String>>;
}

/// Production direct resolver backed by `hio_dns::DnsClient` in `DirectNoCache` mode.
pub struct HioLookup<D: UdpDriver> {
  client: Rc<DnsClient<D>>,
  server: SocketAddr,
  transient_err: Cell<bool>,
}

impl<D: UdpDriver + hio_trait::TcpDriver> HioLookup<D> {
  /// Creates a direct lookup client pinned to one authoritative server address.
  #[must_use]
  pub fn new(core: hio_net::NetCore<D>, server: SocketAddr, timeout: Duration) -> Self {
    Self {
      client: Rc::new(DnsClient::new(core, timeout)),
      server,
      transient_err: Cell::new(false),
    }
  }

  async fn query_rdata(&self, name: &str, qtype: QType) -> Vec<RData> {
    let req = ClientQuery::new(self.server, name, qtype, QueryMode::DirectNoCache);
    let msg = match self.client.query(&req).await {
      Ok(msg) => msg,
      Err(err) => {
        if !matches!(err, DnsError::NxDomain | DnsError::InvalidName) {
          self.transient_err.set(true);
        }
        return Vec::new();
      }
    };
    let rcode = msg.header.rcode_raw();
    if rcode != RCode::NoError.code() && rcode != RCode::NxDomain.code() {
      self.transient_err.set(true);
      return Vec::new();
    }
    msg
      .answer_li
      .into_iter()
      .filter(|rr| rr.rtype() == qtype.code())
      .map(|rr| rr.rdata)
      .collect()
  }
}

/// Decodes UTF-8 TXT records from an RRset, rejecting the RRset on non-UTF-8 bytes.
#[must_use]
pub fn decode_txt_rrset(rdata_li: impl IntoIterator<Item = RData>) -> Option<Vec<String>> {
  let mut out = Vec::new();
  for rdata in rdata_li {
    if let RData::Txt(bytes) = rdata {
      let text = String::from_utf8(bytes).ok()?;
      out.push(text);
    }
  }
  Some(out)
}

impl<D: UdpDriver + hio_trait::TcpDriver> LookupSpi for HioLookup<D> {
  fn clear_transient_err(&self) {
    self.transient_err.set(false);
  }

  fn take_transient_err(&self) -> bool {
    self.transient_err.replace(false)
  }
  async fn txt(&self, name: &str) -> Vec<String> {
    match decode_txt_rrset(self.query_rdata(name, QType::Txt).await) {
      Some(li) => li,
      None => Vec::new(),
    }
  }

  async fn cname(&self, name: &str) -> Option<String> {
    self
      .query_rdata(name, QType::Cname)
      .await
      .into_iter()
      .find_map(|rdata| match rdata {
        RData::Cname(target) => Some(target),
        _ => None,
      })
  }

  async fn mx(&self, name: &str) -> Vec<String> {
    self
      .query_rdata(name, QType::Mx)
      .await
      .into_iter()
      .filter_map(|rdata| match rdata {
        RData::Mx { exchange, .. } => Some(exchange),
        _ => None,
      })
      .collect()
  }

  async fn aaaa(&self, name: &str) -> Vec<Ipv6Addr> {
    self
      .query_rdata(name, QType::Aaaa)
      .await
      .into_iter()
      .filter_map(|rdata| match rdata {
        RData::Aaaa(bytes) => Some(Ipv6Addr::from(bytes)),
        _ => None,
      })
      .collect()
  }

  async fn ptr(&self, name: &str) -> Vec<String> {
    self
      .query_rdata(name, QType::Ptr)
      .await
      .into_iter()
      .filter_map(|rdata| match rdata {
        RData::Ptr(target) => Some(target),
        _ => None,
      })
      .collect()
  }
}
