//! RFC 6698 / RFC 7672 DNSSEC DANE (`TLSA`) policy resolution and `ClientConfig` wiring.

use std::net::SocketAddr;

use dane_tlsa::{TlsaEntry, build_dane_client_cfg};
use hio_cert::SharedCfg;
use hio_dns::{DnsClient, DnsError, QueryMode, dns_wire::RCode};
use hio_trait::{TcpDriver, UdpDriver};
use rustls::ClientConfig;

use crate::error::{Result, SmtpError};

/// DNSSEC + TLSA lookup outcome for one destination MX host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DanePolicy {
  /// No DNSSEC-authenticated TLSA records exist; opportunistic TLS applies.
  None,
  /// DNSSEC validation failed or returned unusable records; defer without downgrade.
  Bogus(String),
  /// DNSSEC-authenticated TLSA entries mandate DANE verification.
  Secure(Vec<TlsaEntry>),
}

/// Evaluates whether `mx_host:port` publishes DNSSEC-authenticated DANE `TLSA` records.
pub async fn resolve_dane_policy<D: UdpDriver + TcpDriver>(
  dns: &DnsClient<D>,
  dns_server: SocketAddr,
  mx_host: &str,
  port: u16,
) -> DanePolicy {
  let owner = format!("_{port}._tcp.{mx_host}");
  let reply = match dns
    .query_tlsa_at(dns_server, &owner, QueryMode::Cached)
    .await
  {
    Ok(reply) => reply,
    Err(DnsError::InvalidName) => return DanePolicy::None,
    Err(err) => {
      return DanePolicy::Bogus(format!("DNSSEC/TLSA lookup failed for {owner}: {err}"));
    }
  };

  if reply.truncated {
    return DanePolicy::Bogus(format!("TLSA DNS query truncated for {owner}"));
  }
  if !reply.ad {
    return DanePolicy::None;
  }
  if reply.rcode == RCode::NxDomain.code() {
    return DanePolicy::None;
  }
  if reply.rcode != RCode::NoError.code() {
    return DanePolicy::Bogus(format!("TLSA DNS query returned rcode {}", reply.rcode));
  }
  if reply.tlsa_li.is_empty() {
    return DanePolicy::None;
  }

  let usable: Vec<TlsaEntry> = reply
    .tlsa_li
    .into_iter()
    .map(|rec| TlsaEntry::new(rec.usage, rec.selector, rec.matching_type, rec.cert_data))
    .filter(TlsaEntry::is_usable)
    .collect();

  if usable.is_empty() {
    return DanePolicy::Bogus(format!(
      "DNSSEC-signed TLSA RRset at {owner} has no usable DANE-TA/DANE-EE record"
    ));
  }
  DanePolicy::Secure(usable)
}

/// Builds a [`ClientConfig`] enforcing `entry_li` using `base_cfg`'s crypto provider.
pub(crate) fn build_dane_client_config(
  entry_li: Vec<TlsaEntry>,
  base_cfg: &ClientConfig,
) -> Result<SharedCfg<ClientConfig>> {
  build_dane_client_cfg(entry_li, base_cfg)
    .map_err(|err| SmtpError::Protocol(format!("DANE TLS builder failed: {err}")))
}
