//! Per-core `!Send` outbound SMTP delivery client with MX/TLSA lookup,
//! IPv6-first source IP selection, `STARTTLS`, and DKIM signing.

use core::time::Duration;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use hio_cert::{
  SharedCfg,
  client::{ClientVerifyMode, client_config},
};
use hio_conn::connect_tcp_with_picker;
use hio_dns::{
  DnsClient, QueryMode,
  dns_wire::{QType, RCode, RData},
};
use hio_exec::timeout;
use hio_net::NetCore;
use hio_trait::{TcpDriver, UdpDriver};
use ihash::{HashMap, HashMapExt};
use mail_auth_core::DkimSigner;
use mime_stream::DotStuffer;
use rustls::ClientConfig;

use crate::{
  error::{Result, SmtpError},
  io::BufferedConn,
  proto::{DEFAULT_IO_TIMEOUT, ehlo_has_starttls, sanitize_reply_msg, split_email_domain},
  spi::SmtpOutboundSpi,
};

/// Default outbound SMTP destination port.
pub const DEFAULT_SMTP_PORT: u16 = 25;
/// Default TCP connect deadline for outbound delivery attempts.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Chunk size emitted while dot-stuffing outbound message payloads.
const SEND_CHUNK_BYTE: usize = 16 * 1024;

/// Terminal delivery result for one recipient.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SendOutcome {
  /// Message was accepted with a 2xx response.
  Delivered {
    mx_host: String,
    src_ip: Option<IpAddr>,
    code: u16,
    msg: String,
  },
  /// Delivery encountered a transient 4xx or transport failure and should retry later.
  TempFail {
    mx_host: String,
    src_ip: Option<IpAddr>,
    code: u16,
    msg: String,
  },
  /// Recipient or message was permanently rejected with a 5xx response.
  PermFail {
    mx_host: String,
    src_ip: Option<IpAddr>,
    code: u16,
    msg: String,
  },
}

/// Delivery outcome paired with its recipient email address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RcptSendResult {
  /// Recipient envelope address.
  pub rcpt: String,
  /// Terminal delivery outcome.
  pub outcome: SendOutcome,
}

/// Configuration for [`SmtpClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SmtpClientCfg {
  /// DNS resolver queried for `MX`, `AAAA`, `A`, and `TLSA` records.
  pub dns_server: SocketAddr,
  /// TCP connect timeout per MX address attempt.
  pub connect_timeout: Duration,
  /// Per-command and body I/O timeout.
  pub io_timeout: Duration,
  /// Reject delivery if the peer does not support or fails `STARTTLS`.
  pub require_tls: bool,
  /// Attempt IPv6 addresses before IPv4 when both resolve.
  pub prefer_v6: bool,
  /// Destination SMTP port (defaults to `25`).
  pub default_port: u16,
}

impl SmtpClientCfg {
  /// Creates default client configuration querying `dns_server`.
  pub fn new(dns_server: SocketAddr) -> Self {
    Self {
      dns_server,
      connect_timeout: DEFAULT_CONNECT_TIMEOUT,
      io_timeout: DEFAULT_IO_TIMEOUT,
      require_tls: false,
      prefer_v6: true,
      default_port: DEFAULT_SMTP_PORT,
    }
  }
}

/// Resolved MX candidate sorted by RFC 5321 preference.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MxTarget {
  pref: u16,
  host: String,
}

/// Explicit destination endpoint passed to [`SmtpClient::send_direct`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DirectTarget<'a> {
  /// Target socket address to dial directly.
  pub addr: SocketAddr,
  /// Hostname used for TLS SNI verification and reporting.
  pub server_name: &'a str,
}

impl<'a> DirectTarget<'a> {
  /// Creates a direct delivery target.
  #[inline]
  pub const fn new(addr: SocketAddr, server_name: &'a str) -> Self {
    Self { addr, server_name }
  }
}

/// Internal parameters for one SMTP delivery attempt over a connected stream.
struct DeliveryReq<'a> {
  mx_host: &'a str,
  src_ip: Option<IpAddr>,
  sender: &'a str,
  sender_domain: &'a str,
  rcpt_li: &'a [String],
  raw_msg: &'a [u8],
  dane_required: bool,
}

/// Per-core `!Send` outbound SMTP client.
pub struct SmtpClient<D: TcpDriver + UdpDriver, O: SmtpOutboundSpi> {
  core: NetCore<D>,
  cfg: SmtpClientCfg,
  outbound: O,
  dns: DnsClient<D>,
  tls_cfg: SharedCfg<ClientConfig>,
}

impl<D: TcpDriver + UdpDriver, O: SmtpOutboundSpi> SmtpClient<D, O> {
  /// Creates an outbound client with an explicit rustls [`ClientConfig`].
  pub fn new(
    core: NetCore<D>,
    cfg: SmtpClientCfg,
    outbound: O,
    tls_cfg: SharedCfg<ClientConfig>,
  ) -> Self {
    let dns = DnsClient::new(core.clone(), cfg.io_timeout);
    Self {
      core,
      cfg,
      outbound,
      dns,
      tls_cfg,
    }
  }

  /// Creates an outbound client using [`hio_cert::client::client_config`].
  ///
  /// # Errors
  ///
  /// Returns [`SmtpError::Protocol`] if the trust store or rustls config fails.
  pub fn with_tls_mode(
    core: NetCore<D>,
    cfg: SmtpClientCfg,
    outbound: O,
    mode: ClientVerifyMode,
  ) -> Result<Self> {
    let raw_cfg = client_config(mode).map_err(|err| SmtpError::Protocol(err.to_string()))?;
    Ok(Self::new(core, cfg, outbound, SharedCfg::new(raw_cfg)))
  }

  /// Returns a reference to the outbound SPI instance.
  #[inline]
  pub fn outbound(&self) -> &O {
    &self.outbound
  }

  /// Returns a reference to the client configuration.
  #[inline]
  pub fn cfg(&self) -> &SmtpClientCfg {
    &self.cfg
  }

  /// Resolves target MX records and delivers `raw_rfc5322` grouped by recipient domain.
  ///
  /// Each recipient receives an individual [`SendOutcome`] so a `5xx` rejection
  /// for one recipient never blocks delivery to other recipients in the same domain.
  ///
  /// # Errors
  ///
  /// Returns [`SmtpError::InvalidAddr`] when a recipient lacks a domain or
  /// [`SmtpError::Dkim`] / [`SmtpError::Spi`] on local signing or hook errors.
  pub async fn send_mail(
    &self,
    sender: &str,
    sender_domain: &str,
    rcpt_li: &[String],
    raw_rfc5322: &[u8],
  ) -> Result<Vec<RcptSendResult>> {
    if rcpt_li.is_empty() {
      return Ok(Vec::new());
    }

    let signed_payload = self.prepare_payload(sender_domain, raw_rfc5322).await?;
    let mut group_map: HashMap<String, Vec<String>> = HashMap::new();
    let mut domain_order: Vec<String> = Vec::new();
    for rcpt in rcpt_li {
      let Some(domain) = split_email_domain(rcpt) else {
        return Err(SmtpError::InvalidAddr(rcpt.clone()));
      };
      let key = domain.to_ascii_lowercase();
      if !group_map.contains_key(&key) {
        domain_order.push(key.clone());
      }
      group_map.entry(key).or_default().push(rcpt.clone());
    }

    let mut result_map: HashMap<String, SendOutcome> = HashMap::new();
    for domain in domain_order {
      let Some(batch) = group_map.remove(&domain) else {
        continue;
      };
      let batch_res = self
        .deliver_domain(&domain, sender, sender_domain, &batch, &signed_payload)
        .await?;
      for item in batch_res {
        result_map.insert(item.rcpt, item.outcome);
      }
    }

    let mut ordered = Vec::with_capacity(rcpt_li.len());
    for rcpt in rcpt_li {
      let outcome = result_map
        .remove(rcpt)
        .unwrap_or_else(|| SendOutcome::TempFail {
          mx_host: String::new(),
          src_ip: None,
          code: 451,
          msg: "delivery outcome missing".to_owned(),
        });
      ordered.push(RcptSendResult {
        rcpt: rcpt.clone(),
        outcome,
      });
    }
    Ok(ordered)
  }

  /// Delivers `raw_rfc5322` directly to `target`, bypassing DNS MX lookup.
  ///
  /// The source IP picker and DKIM signer are still invoked identically to [`Self::send_mail`].
  ///
  /// # Errors
  ///
  /// Returns connect, TLS, timeout, DKIM, or SPI errors.
  pub async fn send_direct(
    &self,
    target: DirectTarget<'_>,
    sender: &str,
    sender_domain: &str,
    rcpt_li: &[String],
    raw_rfc5322: &[u8],
  ) -> Result<Vec<RcptSendResult>> {
    if rcpt_li.is_empty() {
      return Ok(Vec::new());
    }
    let payload = self.prepare_payload(sender_domain, raw_rfc5322).await?;
    let dial = connect_tcp_with_picker(
      self.core.clone(),
      target.addr,
      target.server_name,
      sender_domain,
      0,
      self.outbound.picker(),
    );
    let tcp = match timeout(self.cfg.connect_timeout, dial).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Conn(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    let src_ip = tcp.local_addr().ok().map(|addr| addr.ip());
    let req = DeliveryReq {
      mx_host: target.server_name,
      src_ip,
      sender,
      sender_domain,
      rcpt_li,
      raw_msg: &payload,
      dane_required: false,
    };
    self
      .deliver_on_stream(
        BufferedConn::plain(tcp, self.core.shared_pool(), self.cfg.io_timeout),
        &req,
      )
      .await
  }

  /// Resolves MX hosts, checks optional TLSA records, and attempts delivery in priority order.
  async fn deliver_domain(
    &self,
    domain: &str,
    sender: &str,
    sender_domain: &str,
    rcpt_li: &[String],
    payload: &[u8],
  ) -> Result<Vec<RcptSendResult>> {
    let mx_li = match self.resolve_mx_li(domain).await {
      Ok(li) => li,
      Err(SmtpError::Rejected { code, msg }) => {
        return Ok(fill_perm_fail(rcpt_li, domain, code, msg));
      }
      Err(err) => {
        return Ok(fill_temp_fail(rcpt_li, domain, 451, err.to_string()));
      }
    };

    let mut last_err: Option<(String, u16, String)> = None;
    let mut attempt: u16 = 0;

    for mx in mx_li {
      let dane_required = self.has_tlsa_record(&mx.host).await;
      let addr_li = self.resolve_host_addr_li(&mx.host).await;
      if addr_li.is_empty() {
        last_err = Some((mx.host, 450, "no A or AAAA record found".to_owned()));
        continue;
      }

      for ip in addr_li {
        let target = SocketAddr::new(ip, self.cfg.default_port);
        let cur_attempt = attempt;
        attempt = attempt.saturating_add(1);
        let dial = connect_tcp_with_picker(
          self.core.clone(),
          target,
          &mx.host,
          sender_domain,
          cur_attempt,
          self.outbound.picker(),
        );
        let tcp = match timeout(self.cfg.connect_timeout, dial).await {
          Ok(Ok(stream)) => stream,
          Ok(Err(err)) => {
            last_err = Some((mx.host.clone(), 451, err.to_string()));
            continue;
          }
          Err(_elapsed) => {
            last_err = Some((mx.host.clone(), 451, "connect timeout".to_owned()));
            continue;
          }
        };
        let src_ip = tcp.local_addr().ok().map(|addr| addr.ip());
        let req = DeliveryReq {
          mx_host: &mx.host,
          src_ip,
          sender,
          sender_domain,
          rcpt_li,
          raw_msg: payload,
          dane_required,
        };
        match self
          .deliver_on_stream(
            BufferedConn::plain(tcp, self.core.shared_pool(), self.cfg.io_timeout),
            &req,
          )
          .await
        {
          Ok(res) => return Ok(res),
          Err(err) => {
            last_err = Some((mx.host.clone(), 451, err.to_string()));
          }
        }
      }
    }

    let (mx_host, code, msg) =
      last_err.unwrap_or_else(|| (domain.to_owned(), 451, "no reachable MX host".to_owned()));
    Ok(fill_temp_fail(rcpt_li, &mx_host, code, msg))
  }

  /// Queries `MX` records for `domain`, falling back to implicit host delivery when absent.
  async fn resolve_mx_li(&self, domain: &str) -> Result<Vec<MxTarget>> {
    let msg = self
      .dns
      .query_at(self.cfg.dns_server, domain, QType::Mx, QueryMode::Cached)
      .await?;
    if msg.header.rcode() == Some(RCode::NxDomain) {
      return Err(SmtpError::Rejected {
        code: 550,
        msg: format!("domain {domain} does not exist"),
      });
    }

    let mut mx_li = Vec::new();
    for rr in msg.answer_li {
      if let RData::Mx { pref, exchange } = rr.rdata {
        let trimmed = exchange.trim_end_matches('.');
        if pref == 0 && trimmed.is_empty() {
          return Err(SmtpError::Rejected {
            code: 556,
            msg: "domain does not accept mail (null MX)".to_owned(),
          });
        }
        if !trimmed.is_empty() {
          mx_li.push(MxTarget {
            pref,
            host: trimmed.to_owned(),
          });
        }
      }
    }
    if mx_li.is_empty() {
      mx_li.push(MxTarget {
        pref: 0,
        host: domain.trim_end_matches('.').to_owned(),
      });
    } else {
      mx_li.sort_by_key(|entry| entry.pref);
    }
    Ok(mx_li)
  }

  /// Resolves `AAAA` and `A` addresses ordered by `self.cfg.prefer_v6`.
  async fn resolve_host_addr_li(&self, host: &str) -> Vec<IpAddr> {
    let mut v6_li = Vec::new();
    let mut v4_li = Vec::new();
    if let Ok(msg) = self
      .dns
      .query_at(self.cfg.dns_server, host, QType::Aaaa, QueryMode::Cached)
      .await
    {
      for rr in msg.answer_li {
        if let RData::Aaaa(octet) = rr.rdata {
          let ip = IpAddr::V6(Ipv6Addr::from(octet));
          if !v6_li.contains(&ip) {
            v6_li.push(ip);
          }
        }
      }
    }
    if let Ok(msg) = self
      .dns
      .query_at(self.cfg.dns_server, host, QType::A, QueryMode::Cached)
      .await
    {
      for rr in msg.answer_li {
        if let RData::A(octet) = rr.rdata {
          let ip = IpAddr::V4(Ipv4Addr::from(octet));
          if !v4_li.contains(&ip) {
            v4_li.push(ip);
          }
        }
      }
    }

    let mut out = Vec::with_capacity(v6_li.len() + v4_li.len());
    if self.cfg.prefer_v6 {
      out.extend(v6_li);
      out.extend(v4_li);
    } else {
      out.extend(v4_li);
      out.extend(v6_li);
    }
    out
  }

  /// Checks whether `_<port>._tcp.<mx_host>` publishes any `TLSA` record (DANE hint).
  async fn has_tlsa_record(&self, mx_host: &str) -> bool {
    let owner = format!("_{}._tcp.{mx_host}", self.cfg.default_port);
    let Ok(msg) = self
      .dns
      .query_at(self.cfg.dns_server, &owner, QType::Tlsa, QueryMode::Cached)
      .await
    else {
      return false;
    };
    msg
      .answer_li
      .iter()
      .any(|rr| matches!(rr.rdata, RData::Tlsa { .. }))
  }

  /// Prepends a `DKIM-Signature` header when the outbound SPI supplies a key.
  async fn prepare_payload(&self, sender_domain: &str, raw_rfc5322: &[u8]) -> Result<Vec<u8>> {
    let maybe_key = self
      .outbound
      .dkim_key(sender_domain)
      .await
      .map_err(|err| SmtpError::Spi(err.to_string()))?;
    let Some(mat) = maybe_key else {
      return Ok(raw_rfc5322.to_vec());
    };
    let mut signer = DkimSigner::new(mat.domain, mat.selector, mat.key);
    if !mat.header_li.is_empty() {
      signer = signer.with_header_li(mat.header_li);
    }
    let sig_header = signer.sign(raw_rfc5322)?;
    let mut signed = Vec::with_capacity(sig_header.len() + 2 + raw_rfc5322.len());
    signed.extend_from_slice(sig_header.as_bytes());
    signed.extend_from_slice(b"\r\n");
    signed.extend_from_slice(raw_rfc5322);
    Ok(signed)
  }

  /// Executes one complete SMTP client transaction on an established connection.
  async fn deliver_on_stream(
    &self,
    mut conn: BufferedConn<D>,
    req: &DeliveryReq<'_>,
  ) -> Result<Vec<RcptSendResult>> {
    let (greet_code, greet_msg) = conn.read_reply().await?;
    if greet_code >= 500 {
      return Ok(fill_perm_fail_src(
        req.rcpt_li,
        req.mx_host,
        req.src_ip,
        greet_code,
        greet_msg,
      ));
    }
    if greet_code >= 400 {
      return Ok(fill_temp_fail_src(
        req.rcpt_li,
        req.mx_host,
        req.src_ip,
        greet_code,
        greet_msg,
      ));
    }

    let lookup_ip = req.src_ip.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    let helo = self
      .outbound
      .helo_host(lookup_ip, req.sender_domain)
      .await
      .map_err(|err| SmtpError::Spi(err.to_string()))?;
    let ehlo_cmd = format!("EHLO {}\r\n", sanitize_reply_msg(&helo));
    conn.write_all(ehlo_cmd.as_bytes()).await?;
    let (ehlo_code, ehlo_text) = conn.read_reply().await?;
    if ehlo_code >= 400 {
      let msg = ehlo_text;
      let _ = conn.write_all(b"QUIT\r\n").await;
      return Ok(if ehlo_code >= 500 {
        fill_perm_fail_src(req.rcpt_li, req.mx_host, req.src_ip, ehlo_code, msg)
      } else {
        fill_temp_fail_src(req.rcpt_li, req.mx_host, req.src_ip, ehlo_code, msg)
      });
    }

    let must_tls = self.cfg.require_tls || req.dane_required;
    if ehlo_has_starttls(&ehlo_text) {
      conn.write_all(b"STARTTLS\r\n").await?;
      let (tls_code, tls_msg) = conn.read_reply().await?;
      if tls_code == 220 {
        conn
          .upgrade_client_tls(req.mx_host, &self.tls_cfg)
          .await?;
        conn.write_all(ehlo_cmd.as_bytes()).await?;
        let (re_code, re_msg) = conn.read_reply().await?;
        if re_code >= 400 {
          return Err(SmtpError::TempFail {
            code: re_code,
            msg: re_msg,
          });
        }
      } else if must_tls {
        return Err(SmtpError::TempFail {
          code: tls_code,
          msg: format!("STARTTLS rejected: {tls_msg}"),
        });
      }
    } else if must_tls {
      return Err(SmtpError::Protocol(
        "peer did not advertise required STARTTLS".to_owned(),
      ));
    }

    let mail_cmd = format!("MAIL FROM:<{}>\r\n", sanitize_reply_msg(req.sender));
    conn.write_all(mail_cmd.as_bytes()).await?;
    let (mail_code, mail_msg) = conn.read_reply().await?;
    if mail_code >= 400 {
      let _ = conn.write_all(b"QUIT\r\n").await;
      return Ok(if mail_code >= 500 {
        fill_perm_fail_src(req.rcpt_li, req.mx_host, req.src_ip, mail_code, mail_msg)
      } else {
        fill_temp_fail_src(req.rcpt_li, req.mx_host, req.src_ip, mail_code, mail_msg)
      });
    }

    let mut result_li: Vec<RcptSendResult> = Vec::with_capacity(req.rcpt_li.len());
    let mut accepted_idx_li: Vec<usize> = Vec::with_capacity(req.rcpt_li.len());

    for rcpt in req.rcpt_li {
      let rcpt_cmd = format!("RCPT TO:<{}>\r\n", sanitize_reply_msg(rcpt));
      conn.write_all(rcpt_cmd.as_bytes()).await?;
      let (code, msg) = conn.read_reply().await?;
      if (200..300).contains(&code) {
        accepted_idx_li.push(result_li.len());
        result_li.push(RcptSendResult {
          rcpt: rcpt.clone(),
          outcome: SendOutcome::TempFail {
            mx_host: req.mx_host.to_owned(),
            src_ip: req.src_ip,
            code: 451,
            msg: "DATA not completed".to_owned(),
          },
        });
      } else if code >= 500 {
        result_li.push(RcptSendResult {
          rcpt: rcpt.clone(),
          outcome: SendOutcome::PermFail {
            mx_host: req.mx_host.to_owned(),
            src_ip: req.src_ip,
            code,
            msg,
          },
        });
      } else {
        result_li.push(RcptSendResult {
          rcpt: rcpt.clone(),
          outcome: SendOutcome::TempFail {
            mx_host: req.mx_host.to_owned(),
            src_ip: req.src_ip,
            code,
            msg,
          },
        });
      }
    }

    if accepted_idx_li.is_empty() {
      let _ = conn.write_all(b"QUIT\r\n").await;
      return Ok(result_li);
    }

    conn.write_all(b"DATA\r\n").await?;
    let (data_code, data_msg) = conn.read_reply().await?;
    if data_code != 354 {
      let _ = conn.write_all(b"QUIT\r\n").await;
      for idx in accepted_idx_li {
        result_li[idx].outcome = if data_code >= 500 {
          SendOutcome::PermFail {
            mx_host: req.mx_host.to_owned(),
            src_ip: req.src_ip,
            code: data_code,
            msg: data_msg.clone(),
          }
        } else {
          SendOutcome::TempFail {
            mx_host: req.mx_host.to_owned(),
            src_ip: req.src_ip,
            code: data_code,
            msg: data_msg.clone(),
          }
        };
      }
      return Ok(result_li);
    }

    stream_dot_stuffed(&mut conn, req.raw_msg).await?;
    let (final_code, final_msg) = conn.read_reply().await?;
    let _ = conn.write_all(b"QUIT\r\n").await;

    for idx in accepted_idx_li {
      result_li[idx].outcome = if (200..300).contains(&final_code) {
        SendOutcome::Delivered {
          mx_host: req.mx_host.to_owned(),
          src_ip: req.src_ip,
          code: final_code,
          msg: final_msg.clone(),
        }
      } else if final_code >= 500 {
        SendOutcome::PermFail {
          mx_host: req.mx_host.to_owned(),
          src_ip: req.src_ip,
          code: final_code,
          msg: final_msg.clone(),
        }
      } else {
        SendOutcome::TempFail {
          mx_host: req.mx_host.to_owned(),
          src_ip: req.src_ip,
          code: final_code,
          msg: final_msg.clone(),
        }
      };
    }

    Ok(result_li)
  }
}

/// Streams `payload` through [`DotStuffer`] in fixed-size chunks followed by the terminator.
async fn stream_dot_stuffed<D: TcpDriver>(
  conn: &mut BufferedConn<D>,
  payload: &[u8],
) -> Result<()> {
  let mut stuffer = DotStuffer::new();
  let mut out = Vec::with_capacity(SEND_CHUNK_BYTE + 64);
  for part in payload.chunks(SEND_CHUNK_BYTE) {
    out.clear();
    stuffer.push(part, &mut out);
    if !out.is_empty() {
      conn.write_all(&out).await?;
    }
  }
  out.clear();
  stuffer.finish(&mut out);
  conn.write_all(&out).await
}

/// Builds permanent failures for every recipient without a bound source IP.
fn fill_perm_fail(
  rcpt_li: &[String],
  mx_host: &str,
  code: u16,
  msg: String,
) -> Vec<RcptSendResult> {
  fill_perm_fail_src(rcpt_li, mx_host, None, code, msg)
}

/// Builds temporary failures for every recipient without a bound source IP.
fn fill_temp_fail(
  rcpt_li: &[String],
  mx_host: &str,
  code: u16,
  msg: String,
) -> Vec<RcptSendResult> {
  fill_temp_fail_src(rcpt_li, mx_host, None, code, msg)
}

/// Builds permanent failures for every recipient with an optional source IP.
fn fill_perm_fail_src(
  rcpt_li: &[String],
  mx_host: &str,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: String,
) -> Vec<RcptSendResult> {
  rcpt_li
    .iter()
    .map(|rcpt| RcptSendResult {
      rcpt: rcpt.clone(),
      outcome: SendOutcome::PermFail {
        mx_host: mx_host.to_owned(),
        src_ip,
        code,
        msg: msg.clone(),
      },
    })
    .collect()
}

/// Builds temporary failures for every recipient with an optional source IP.
fn fill_temp_fail_src(
  rcpt_li: &[String],
  mx_host: &str,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: String,
) -> Vec<RcptSendResult> {
  rcpt_li
    .iter()
    .map(|rcpt| RcptSendResult {
      rcpt: rcpt.clone(),
      outcome: SendOutcome::TempFail {
        mx_host: mx_host.to_owned(),
        src_ip,
        code,
        msg: msg.clone(),
      },
    })
    .collect()
}
