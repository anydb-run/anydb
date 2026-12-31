//! Stream retry taken after a truncated or trimmed datagram.

use std::net::SocketAddr;

use hio_trait::{Clock, TcpDriver, UdpDriver};

use super::{FastLookup, Lookup, Resolver, needs_stream, one_addr, reply_to_lookup};
use crate::{
  AddrList,
  cache::{Leg, QueryKey},
  codec::{AddrQType, decode_reply},
  error::Result,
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
      Err(err) if needs_stream(&err) => self.lookup_tcp_key(key).await,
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

  /// Tries every name server over a length-prefixed TCP stream.
  async fn query_tcp(&self, key: &QueryKey) -> Result<Lookup> {
    self
      .retry_nameserver(|nameserver| self.query_tcp_once(key, nameserver))
      .await
  }

  /// Opens one stream, sends the framed question and reads the framed reply.
  async fn query_tcp_once(&self, key: &QueryKey, nameserver: SocketAddr) -> Result<Lookup> {
    let id = self.next_id();
    let (msg, msg_len) = tcp_frame::exchange(
      self.inner.core.clone(),
      tcp_frame::TcpQuery {
        server: nameserver,
        timeout_dur: self.inner.cfg.timeout,
        id,
        host: key.host(),
        qtype_code: key.qtype().code(),
        dnssec: false,
      },
    )
    .await?;
    reply_to_lookup(decode_reply(
      &msg.as_slice()[..msg_len],
      id,
      key.host(),
      key.qtype(),
    )?)
  }
}
