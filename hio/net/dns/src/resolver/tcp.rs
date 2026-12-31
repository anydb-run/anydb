//! Stream retry taken after a truncated or trimmed datagram.

use std::net::SocketAddr;

use dns_wire::Message;
use hio_trait::{Clock, TcpDriver, UdpDriver};

use super::{
  FastLookup, Lookup, ReplyOutcome, Resolver, is_truncated, one_addr, reply_outcome_from_msg,
};
use crate::{
  AddrList,
  cache::{Leg, QueryKey},
  codec::{AddrQType, validate_msg_question},
  error::{DnsError, Result},
  tcp_frame,
};

impl<D: UdpDriver + TcpDriver, C: Clock + 'static> Resolver<D, C> {
  /// Resolves `host`, retrying over TCP when the UDP reply is truncated.
  ///
  /// This is the variant to use with a dual-protocol driver: RFC 1035 lets a
  /// server truncate a datagram that does not fit the UDP limit, and the full
  /// answer is then only reachable over the stream transport. A kernel that
  /// trims an oversized datagram to its own buffer size (a 1232-byte reply is
  /// common on macOS) leaves no `TC` bit to observe, so a reply that no longer
  /// parses retries over the stream transport for the same reason.
  ///
  /// # Errors
  ///
  /// Propagates the errors of [`Resolver::resolve`] and the TCP exchange.
  ///
  /// # Panics
  ///
  /// Polling the returned future panics when a network attempt is needed and no
  /// core context is entered.
  pub async fn resolve_auto(&self, host: &str, qtype: AddrQType) -> Result<AddrList> {
    if let Some(addr) = self.host_map_one(host, qtype) {
      return Ok(one_addr(addr));
    }
    let key = match self.resolve_fast(host, qtype)? {
      FastLookup::List(addr_li) => return Ok(addr_li),
      FastLookup::Shared(addr_li) => return Ok(addr_li.as_ref().clone()),
      FastLookup::Negative(kind) => return Err(kind.err()),
      FastLookup::Miss(key) => key,
    };
    match self.lookup_udp_key(key.clone()).await {
      Err(err) if is_truncated(&err) => self.lookup_tcp_key(key).await,
      other => other,
    }
  }

  /// Runs the TCP leg of [`Resolver::resolve_auto`] through the same cache.
  async fn lookup_tcp_key(&self, key: QueryKey) -> Result<AddrList> {
    self
      .lookup_with(
        key,
        Leg::Tcp,
        |key| async move { self.query_tcp(&key).await },
      )
      .await
  }

  /// Tries every name server over a length-prefixed TCP stream, following CNAME referrals.
  async fn query_tcp(&self, key: &QueryKey) -> Result<Lookup> {
    let qtype = key.qtype();
    self
      .resolve_hops(key.host(), qtype, |host| async move {
        self
          .retry_nameserver_until(
            |_| false,
            |nameserver| self.query_tcp_once(&host, qtype, nameserver),
          )
          .await
      })
      .await
  }

  /// Opens one stream, sends the framed question and reads the framed reply.
  async fn query_tcp_once(
    &self,
    host: &str,
    qtype: AddrQType,
    nameserver: SocketAddr,
  ) -> Result<ReplyOutcome> {
    let id = self.next_id();
    let (raw, msg_len) = tcp_frame::exchange(
      self.inner.core.clone(),
      tcp_frame::TcpQuery {
        server: nameserver,
        timeout_dur: self.inner.cfg.timeout,
        id,
        host,
        qtype_code: qtype.code(),
        dnssec: false,
      },
    )
    .await?;
    let msg = Message::decode(&raw.as_slice()[..msg_len]).map_err(|_| DnsError::MalformedPkt)?;
    validate_msg_question(&msg, id, host, qtype.code())?;
    reply_outcome_from_msg(&msg, qtype)
  }
}
