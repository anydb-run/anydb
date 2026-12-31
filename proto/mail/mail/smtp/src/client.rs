//! Per-core `!Send` outbound SMTP delivery client with bounded connection pooling,
//! `EHLO` capability caching, staged timeouts, opportunistic TLS negative caching,
//! MX/TLSA lookup, IPv6-first source IP selection, `STARTTLS`, and DKIM signing.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

use hio_cert::SharedCfg;
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi, connect_tcp_with_picker};
use hio_ctrl::{SPLITMIX_GAMMA, splitmix64};
use hio_dns::{
  DnsClient, DnsError, QueryMode,
  dns_wire::{Message, QType, RCode, RData},
};
use hio_exec::timeout;
use hio_net::NetCore;
use hio_tcp::{TcpSock, TcpStream};
use hio_trait::{AsKtlsFd, Domain, ErrorKind, IoError, SockCfg, TcpDriver, UdpDriver};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use mail_auth_core::DkimSigner;
use rustls::ClientConfig;

use crate::{
  client_cfg::{DirectTarget, FailStage, RcptSendResult, SendOutcome, SmtpClientCfg},
  client_tx::{
    DeliveryReq, FailInfo, PooledOutcome, PreparedPayload, StreamAttempt, TxCtx, deliver_on_fresh,
    deliver_on_pooled, fill_perm_fail, fill_temp_fail_stage, now_ns,
  },
  dane::{DanePolicy, build_dane_client_config, resolve_dane_policy},
  error::{Result, SmtpError},
  io::BufferedConn,
  pool::{ClientPool, PoolKey, PoolTlsMode},
  proto::{DEFAULT_MAX_RCPT_CNT, EhloCaps, is_valid_mailbox, split_email_domain},
  spi::SmtpOutboundSpi,
};

/// Maximum number of MX hosts attempted per domain delivery.
const MAX_MX_HOSTS: usize = 32;
/// Maximum number of IP addresses attempted per MX host.
const MAX_ADDR_PER_MX: usize = 16;

/// Resolved MX candidate sorted by RFC 5321 preference.
#[derive(Debug, Clone, PartialEq, Eq)]
struct MxTarget {
  pref: u16,
  host: String,
}

/// Per-core `!Send` outbound SMTP client with bounded connection pooling.
pub struct SmtpClient<D: TcpDriver + UdpDriver, O: SmtpOutboundSpi>
where
  D::Sock: AsKtlsFd,
{
  core: NetCore<D>,
  cfg: SmtpClientCfg,
  outbound: O,
  dns: DnsClient<D>,
  tls_cfg: SharedCfg<ClientConfig>,
  pool: RefCell<ClientPool<D>>,
  rng_state: Cell<Option<u64>>,
}

impl<D: TcpDriver + UdpDriver, O: SmtpOutboundSpi> SmtpClient<D, O>
where
  D::Sock: AsKtlsFd,
{
  /// Creates an outbound client with an explicit rustls [`ClientConfig`].
  pub fn new(
    core: NetCore<D>,
    cfg: SmtpClientCfg,
    outbound: O,
    tls_cfg: SharedCfg<ClientConfig>,
  ) -> Self {
    let dns = DnsClient::new(core.clone(), cfg.timeouts.command);
    let pool = ClientPool::new(cfg.max_pool_conn, cfg.timeouts.idle, cfg.tls_neg_ttl);
    Self {
      core,
      cfg,
      outbound,
      dns,
      tls_cfg,
      pool: RefCell::new(pool),
      rng_state: Cell::new(None),
    }
  }

  /// Returns a reference to the outbound SPI instance.
  #[inline]
  pub fn outbound(&self) -> &O {
    &self.outbound
  }

  /// Returns the number of idle connections currently stored in the per-core pool.
  #[inline]
  pub fn pool_len(&self) -> usize {
    self.pool.borrow().len()
  }

  /// Evicts expired idle connections and stale cache entries, returning evicted connection count.
  pub fn evict_idle(&self) -> Result<usize> {
    let now = now_ns()?;
    Ok(self.pool.borrow_mut().evict_expired(now))
  }

  /// Returns cached `EHLO` capabilities for `(mx_host, port, tls_active)` if still valid.
  pub fn cached_ehlo_caps(
    &self,
    mx_host: &str,
    port: u16,
    tls_active: bool,
  ) -> Result<Option<EhloCaps>> {
    let now = now_ns()?;
    Ok(
      self
        .pool
        .borrow_mut()
        .cached_ehlo(mx_host, port, tls_active, now),
    )
  }

  fn tx_ctx(&self) -> TxCtx<'_, D, O> {
    TxCtx {
      cfg: &self.cfg,
      outbound: &self.outbound,
      tls_cfg: &self.tls_cfg,
      pool: &self.pool,
    }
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
    if !sender.is_empty() && !is_valid_mailbox(sender) {
      return Err(SmtpError::InvalidAddr(sender.to_owned()));
    }

    let mut seen_rcpt: HashSet<&str> = HashSet::with_capacity(rcpt_li.len());
    let mut group_map: HashMap<String, Vec<String>> = HashMap::new();
    let mut domain_order: Vec<String> = Vec::new();
    for rcpt in rcpt_li {
      if !is_valid_mailbox(rcpt) {
        return Err(SmtpError::InvalidAddr(rcpt.clone()));
      }
      let Some(domain) = split_email_domain(rcpt) else {
        return Err(SmtpError::InvalidAddr(rcpt.clone()));
      };
      if !seen_rcpt.insert(rcpt.as_str()) {
        continue;
      }
      let key = domain.to_ascii_lowercase();
      if !group_map.contains_key(&key) {
        domain_order.push(key.clone());
      }
      group_map.entry(key).or_default().push(rcpt.clone());
    }

    let payload = self.prepare_payload(sender_domain, raw_rfc5322).await?;

    let mut result_map: HashMap<String, SendOutcome> = HashMap::new();
    for domain in domain_order {
      let Some(batch) = group_map.remove(&domain) else {
        continue;
      };
      for chunk in batch.chunks(DEFAULT_MAX_RCPT_CNT) {
        let batch_res = self
          .deliver_domain(&domain, sender, sender_domain, chunk, &payload)
          .await?;
        for item in batch_res {
          result_map.insert(item.rcpt, item.outcome);
        }
      }
    }

    let mut ordered = Vec::with_capacity(rcpt_li.len());
    for rcpt in rcpt_li {
      let outcome = result_map.get(rcpt).cloned().ok_or_else(|| {
        SmtpError::Protocol(format!("missing delivery outcome for recipient {rcpt}"))
      })?;
      ordered.push(RcptSendResult {
        rcpt: rcpt.clone(),
        outcome,
      });
    }
    Ok(ordered)
  }

  /// Delivers `raw_rfc5322` directly to `target`, bypassing DNS MX lookup and connection pooling.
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
    if !sender.is_empty() && !is_valid_mailbox(sender) {
      return Err(SmtpError::InvalidAddr(sender.to_owned()));
    }
    for rcpt in rcpt_li {
      if !rcpt.eq_ignore_ascii_case("postmaster") && !is_valid_mailbox(rcpt) {
        return Err(SmtpError::InvalidAddr(rcpt.clone()));
      }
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
    let tcp = match timeout(self.cfg.timeouts.connect, dial).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Conn(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    let src_ip = tcp.local_addr().ok().map(|addr| addr.ip());
    let tls_mode = if self.cfg.require_tls {
      PoolTlsMode::RequireTls
    } else {
      PoolTlsMode::Opportunistic
    };
    let req = DeliveryReq {
      mx_host: target.server_name,
      port: target.addr.port(),
      src_ip,
      pool_src_ip: None,
      tls_mode,
      sender,
      sender_domain,
      rcpt_li,
      payload: &payload,
      dane_tls: None,
      allow_pool: false,
    };
    let conn = BufferedConn::plain(tcp, self.core.shared_pool(), self.cfg.timeouts.banner);
    let tx_ctx = self.tx_ctx();
    match deliver_on_fresh(&tx_ctx, conn, &req).await? {
      StreamAttempt::Final(res) => Ok(res),
      StreamAttempt::RetryNextMx(info) => Ok(fill_temp_fail_stage(
        rcpt_li,
        &info.mx_host,
        info.src_ip,
        info.code,
        info.msg,
        info.stage,
      )),
    }
  }

  /// Resolves MX hosts, checks optional TLSA records, reuses pooled sessions, and delivers.
  async fn deliver_domain(
    &self,
    domain: &str,
    sender: &str,
    sender_domain: &str,
    rcpt_li: &[String],
    payload: &PreparedPayload<'_>,
  ) -> Result<Vec<RcptSendResult>> {
    let mx_li = match self.resolve_mx_li(domain).await {
      Ok(li) => li,
      Err(SmtpError::Rejected { code, msg }) => {
        return Ok(fill_perm_fail(rcpt_li, domain, code, msg));
      }
      Err(err @ SmtpError::Spi(_)) => return Err(err),
      Err(err) => {
        return Ok(fill_temp_fail_stage(
          rcpt_li,
          domain,
          None,
          451,
          err.to_string(),
          FailStage::Dns,
        ));
      }
    };

    let tx_ctx = self.tx_ctx();
    let mut last_err: Option<FailInfo> = None;
    let mut attempt: u16 = 0;
    let port = self.cfg.default_port;

    for mx in mx_li {
      let dane_tls = match resolve_dane_policy(&self.dns, self.cfg.dns_server, &mx.host, port).await
      {
        DanePolicy::None => None,
        DanePolicy::Bogus(reason) => {
          last_err = Some(FailInfo {
            mx_host: mx.host,
            src_ip: None,
            code: 451,
            msg: reason,
            stage: FailStage::Dns,
            transport_err: false,
          });
          continue;
        }
        DanePolicy::Secure(tlsa_li) => match build_dane_client_config(tlsa_li, &self.tls_cfg) {
          Ok(cfg) => Some(cfg),
          Err(err) => {
            last_err = Some(FailInfo {
              mx_host: mx.host,
              src_ip: None,
              code: 451,
              msg: err.to_string(),
              stage: FailStage::Dns,
              transport_err: false,
            });
            continue;
          }
        },
      };
      let tls_mode = if dane_tls.is_some() {
        PoolTlsMode::Dane
      } else if self.cfg.require_tls {
        PoolTlsMode::RequireTls
      } else {
        PoolTlsMode::Opportunistic
      };
      let must_tls = self.cfg.require_tls || dane_tls.is_some();

      let addr_li = match self.resolve_host_addr_li(&mx.host).await {
        Ok(li) => li,
        Err(err @ SmtpError::Spi(_)) => return Err(err),
        Err(err) => {
          last_err = Some(FailInfo {
            mx_host: mx.host,
            src_ip: None,
            code: 451,
            msg: err.to_string(),
            stage: FailStage::Dns,
            transport_err: true,
          });
          continue;
        }
      };
      if addr_li.is_empty() {
        last_err = Some(FailInfo {
          mx_host: mx.host,
          src_ip: None,
          code: 450,
          msg: "no A or AAAA record found".to_owned(),
          stage: FailStage::Dns,
          transport_err: false,
        });
        continue;
      }

      for ip in addr_li {
        let target = SocketAddr::new(ip, port);
        let cur_attempt = attempt;
        attempt = attempt.saturating_add(1);
        let ctx = DialContext {
          target_host: &mx.host,
          target_addr: target,
          sender_domain,
          attempt: cur_attempt,
        };
        let picked = match self.outbound.picker().pick_source(&ctx).await {
          Ok(src) => src,
          Err(err) => {
            last_err = Some(FailInfo {
              mx_host: mx.host.clone(),
              src_ip: None,
              code: 451,
              msg: err.to_string(),
              stage: FailStage::Connect,
              transport_err: true,
            });
            continue;
          }
        };
        let matched_src = picked.filter(|src| match_family(*src, target));
        let pool_key = PoolKey::new(&mx.host, port, matched_src, tls_mode);
        let mut pooled_mx_failed = false;
        loop {
          let now = now_ns()?;
          let Some(pooled) = self.pool.borrow_mut().take(&pool_key, now) else {
            break;
          };
          let req = DeliveryReq {
            mx_host: &mx.host,
            port,
            src_ip: pooled.local_src_ip,
            pool_src_ip: matched_src,
            tls_mode,
            sender,
            sender_domain,
            rcpt_li,
            payload,
            dane_tls: dane_tls.as_ref(),
            allow_pool: true,
          };
          match deliver_on_pooled(&tx_ctx, pooled, &req).await? {
            PooledOutcome::Done(StreamAttempt::Final(res)) => return Ok(res),
            PooledOutcome::Done(StreamAttempt::RetryNextMx(info)) => {
              last_err = Some(info);
              pooled_mx_failed = true;
              break;
            }
            PooledOutcome::Stale => {}
          }
        }
        if pooled_mx_failed {
          continue;
        }

        let tcp = match self.dial_with_picked(target, &ctx, matched_src).await {
          Ok(stream) => stream,
          Err(info) => {
            last_err = Some(info);
            continue;
          }
        };
        let src_ip = tcp.local_addr().ok().map(|addr| addr.ip());
        let req = DeliveryReq {
          mx_host: &mx.host,
          port,
          src_ip,
          pool_src_ip: matched_src,
          tls_mode,
          sender,
          sender_domain,
          rcpt_li,
          payload,
          dane_tls: dane_tls.as_ref(),
          allow_pool: true,
        };
        let conn = BufferedConn::plain(tcp, self.core.shared_pool(), self.cfg.timeouts.banner);
        match deliver_on_fresh(&tx_ctx, conn, &req).await? {
          StreamAttempt::Final(res) => return Ok(res),
          StreamAttempt::RetryNextMx(info) => {
            let can_clear_retry = !must_tls
              && info.stage == FailStage::StartTls
              && self.cfg.opportunistic_tls_reconnect
              && !self.cfg.tls_neg_ttl.is_zero();
            if can_clear_retry
              && let Ok(retry_tcp) = self.dial_with_picked(target, &ctx, matched_src).await
            {
              let retry_src = retry_tcp.local_addr().ok().map(|addr| addr.ip());
              let retry_req = DeliveryReq {
                src_ip: retry_src,
                ..req
              };
              let retry_conn =
                BufferedConn::plain(retry_tcp, self.core.shared_pool(), self.cfg.timeouts.banner);
              match deliver_on_fresh(&tx_ctx, retry_conn, &retry_req).await? {
                StreamAttempt::Final(res) => return Ok(res),
                StreamAttempt::RetryNextMx(retry_info) => {
                  last_err = Some(retry_info);
                  continue;
                }
              }
            }
            last_err = Some(info);
          }
        }
      }
    }

    let info = last_err.unwrap_or_else(|| FailInfo {
      mx_host: domain.to_owned(),
      src_ip: None,
      code: 451,
      msg: "no reachable MX host".to_owned(),
      stage: FailStage::Connect,
      transport_err: true,
    });
    Ok(fill_temp_fail_stage(
      rcpt_li,
      &info.mx_host,
      info.src_ip,
      info.code,
      info.msg,
      info.stage,
    ))
  }

  /// Dials `target` using an already-picked `matched_src` and reports the dial outcome.
  async fn dial_with_picked(
    &self,
    target: SocketAddr,
    ctx: &DialContext<'_>,
    matched_src: Option<IpAddr>,
  ) -> CoreResult<TcpStream<D>, FailInfo> {
    let dial_fut = async {
      if let Some(src_ip) = matched_src {
        let opt = SockCfg::new()
          .with_freebind(true)
          .with_bind_address_no_port(true)
          .with_nodelay(true);
        let bound = TcpSock::with_opt(self.core.clone(), Domain::from_addr(target), opt)
          .bind(SocketAddr::new(src_ip, 0))?;
        bound.connect(target).await
      } else {
        let stream = TcpStream::connect(self.core.clone(), target).await?;
        stream.set_nodelay(true)?;
        Ok(stream)
      }
    };
    let (res, outcome) = match timeout(self.cfg.timeouts.connect, dial_fut).await {
      Ok(Ok(stream)) => (Ok(stream), DialOutcome::Connected),
      Ok(Err(err)) => {
        let io_err = IoError::from(err);
        let out = if io_err.kind() == ErrorKind::ConnectionRefused {
          DialOutcome::ConnectRefused
        } else {
          DialOutcome::Other
        };
        let info = FailInfo {
          mx_host: ctx.target_host.to_owned(),
          src_ip: matched_src,
          code: 451,
          msg: io_err.to_string(),
          stage: FailStage::Connect,
          transport_err: true,
        };
        (Err(info), out)
      }
      Err(_elapsed) => {
        let info = FailInfo {
          mx_host: ctx.target_host.to_owned(),
          src_ip: matched_src,
          code: 451,
          msg: "connect timeout".to_owned(),
          stage: FailStage::Connect,
          transport_err: true,
        };
        (Err(info), DialOutcome::Timeout)
      }
    };
    self
      .outbound
      .picker()
      .report_outcome(ctx, matched_src, outcome)
      .await;
    res
  }

  /// Queries `MX` records for `domain` and shuffles equal-preference entries.
  async fn resolve_mx_li(&self, domain: &str) -> Result<Vec<MxTarget>> {
    let msg = self
      .dns
      .query_at(self.cfg.dns_server, domain, QType::Mx, QueryMode::Cached)
      .await?;
    let rcode = checked_dns_rcode(&msg)?;
    if rcode == RCode::NxDomain {
      return Err(SmtpError::Rejected {
        code: 550,
        msg: format!("domain {domain} does not exist"),
      });
    }

    let mut mx_li = Vec::new();
    let mut saw_mx = false;
    for rr in msg.answer_li {
      if let RData::Mx { pref, exchange } = rr.rdata {
        saw_mx = true;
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
      if saw_mx {
        return Err(SmtpError::Protocol(format!(
          "domain {domain} returned only empty MX exchange"
        )));
      }
      mx_li.push(MxTarget {
        pref: 0,
        host: domain.trim_end_matches('.').to_owned(),
      });
    } else {
      mx_li.sort_by_key(|entry| entry.pref);
      for group in mx_li.chunk_by_mut(|a, b| a.pref == b.pref) {
        self.shuffle_slice(group)?;
      }
      mx_li.truncate(MAX_MX_HOSTS);
    }
    Ok(mx_li)
  }

  /// Resolves `AAAA` and `A` addresses, shuffling within each family before ordering by `prefer_v6`.
  async fn resolve_host_addr_li(&self, host: &str) -> Result<Vec<IpAddr>> {
    let mut v6_li = Vec::new();
    let mut v4_li = Vec::new();
    let v6_res = self
      .dns
      .query_at(self.cfg.dns_server, host, QType::Aaaa, QueryMode::Cached)
      .await;
    let v6_err = match v6_res {
      Ok(ref msg) => match checked_dns_rcode(msg) {
        Ok(_) => {
          for rr in &msg.answer_li {
            if let RData::Aaaa(octet) = rr.rdata {
              let ip = IpAddr::V6(Ipv6Addr::from(octet));
              if !v6_li.contains(&ip) {
                v6_li.push(ip);
              }
            }
          }
          None
        }
        Err(err) => Some(err),
      },
      Err(err) => Some(err.into()),
    };
    let v4_res = self
      .dns
      .query_at(self.cfg.dns_server, host, QType::A, QueryMode::Cached)
      .await;
    let v4_err = match v4_res {
      Ok(ref msg) => match checked_dns_rcode(msg) {
        Ok(_) => {
          for rr in &msg.answer_li {
            if let RData::A(octet) = rr.rdata {
              let ip = IpAddr::V4(Ipv4Addr::from(octet));
              if !v4_li.contains(&ip) {
                v4_li.push(ip);
              }
            }
          }
          None
        }
        Err(err) => Some(err),
      },
      Err(err) => Some(err.into()),
    };

    if v6_li.is_empty() && v4_li.is_empty() {
      if let Some(err) = v6_err.or(v4_err) {
        return Err(err);
      }
      return Ok(Vec::new());
    }

    self.shuffle_slice(&mut v6_li)?;
    self.shuffle_slice(&mut v4_li)?;
    let mut ordered = if self.cfg.prefer_v6 {
      [v6_li, v4_li].concat()
    } else {
      [v4_li, v6_li].concat()
    };
    ordered.truncate(MAX_ADDR_PER_MX);
    Ok(ordered)
  }

  fn next_rand_u64(&self) -> Result<u64> {
    let cur = match self.rng_state.get() {
      Some(state) => state,
      None => {
        let mut seed_bytes = [0u8; 8];
        getrandom::fill(&mut seed_bytes)
          .map_err(|err| SmtpError::Spi(format!("os entropy failure: {err}")))?;
        u64::from_le_bytes(seed_bytes)
      }
    };
    self.rng_state.set(Some(cur.wrapping_add(SPLITMIX_GAMMA)));
    Ok(splitmix64(cur))
  }

  fn shuffle_slice<T>(&self, slice: &mut [T]) -> Result<()> {
    if slice.len() <= 1 {
      return Ok(());
    }
    for i in (1..slice.len()).rev() {
      let j = (self.next_rand_u64()? as usize) % (i + 1);
      slice.swap(i, j);
    }
    Ok(())
  }

  /// Prepares zero-copy payload, signing and prepending all active `DKIM-Signature` headers.
  async fn prepare_payload<'a>(
    &self,
    sender_domain: &str,
    raw_rfc5322: &'a [u8],
  ) -> Result<PreparedPayload<'a>> {
    let mats = self
      .outbound
      .dkim_key(sender_domain)
      .await
      .map_err(|err| SmtpError::Spi(err.to_string()))?;
    if mats.is_empty() {
      return Ok(PreparedPayload::Borrowed(raw_rfc5322));
    }
    let mut header = Vec::new();
    for mat in mats {
      let mut signer = DkimSigner::new(mat.domain, mat.selector, mat.key);
      if !mat.header_li.is_empty() {
        signer = signer.with_header_li(mat.header_li);
      }
      let sig_header = signer.sign(raw_rfc5322)?;
      header.extend_from_slice(sig_header.as_bytes());
      header.extend_from_slice(b"\r\n");
    }
    Ok(PreparedPayload::Signed {
      header,
      body: raw_rfc5322,
    })
  }
}

fn checked_dns_rcode(msg: &Message) -> Result<RCode> {
  if msg.header.opcode() != 0 {
    return Err(SmtpError::Dns(DnsError::MalformedPkt));
  }
  let mut opt_seen = false;
  for rr in &msg.additional_li {
    if let RData::Opt {
      ext_rcode_flags, ..
    } = rr.rdata
    {
      if opt_seen {
        return Err(SmtpError::Dns(DnsError::MalformedPkt));
      }
      if (ext_rcode_flags >> 24) != 0 {
        return Err(SmtpError::Dns(DnsError::ServerFail));
      }
      opt_seen = true;
    }
  }
  match msg.header.rcode() {
    Some(RCode::NoError) => Ok(RCode::NoError),
    Some(RCode::NxDomain) => Ok(RCode::NxDomain),
    _ => Err(SmtpError::Dns(DnsError::ServerFail)),
  }
}

#[inline]
const fn match_family(src: IpAddr, target: SocketAddr) -> bool {
  matches!(
    (src, target),
    (IpAddr::V4(_), SocketAddr::V4(_)) | (IpAddr::V6(_), SocketAddr::V6(_))
  )
}
