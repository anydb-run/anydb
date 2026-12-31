//! SMTP client wire transaction engine (banner, `EHLO`, `STARTTLS`, `RSET`, `DATA`, pooling).

use core::cell::RefCell;
use std::net::{IpAddr, Ipv4Addr};

use hio_cert::SharedCfg;
use hio_trait::{AsKtlsFd, TcpDriver};
use mime_stream::DotStuffer;
use rustls::ClientConfig;

use crate::{
  client_cfg::{FailStage, RcptSendResult, SendOutcome, SmtpClientCfg},
  error::{Result, SmtpError},
  io::BufferedConn,
  pool::{ClientPool, PoolKey, PoolTlsMode, PooledConn},
  proto::{EhloCaps, is_valid_mailbox, parse_ehlo_caps, sanitize_reply_msg},
  spi::SmtpOutboundSpi,
};

/// Chunk size emitted while dot-stuffing outbound message payloads.
const SEND_CHUNK_BYTE: usize = 16 * 1024;

/// Zero-copy outbound message payload optionally prepended with a DKIM header.
pub(crate) enum PreparedPayload<'a> {
  Borrowed(&'a [u8]),
  Signed { header: Vec<u8>, body: &'a [u8] },
}

impl<'a> PreparedPayload<'a> {
  #[inline]
  pub(crate) fn total_len(&self) -> usize {
    match self {
      Self::Borrowed(body) => body.len(),
      Self::Signed { header, body } => header.len() + body.len(),
    }
  }

  #[inline]
  pub(crate) fn is_ascii(&self) -> bool {
    match self {
      Self::Borrowed(body) => body.is_ascii(),
      Self::Signed { header, body } => header.is_ascii() && body.is_ascii(),
    }
  }
}

/// Internal parameters for one SMTP delivery attempt over a connected stream.
pub(crate) struct DeliveryReq<'a> {
  pub(crate) mx_host: &'a str,
  pub(crate) port: u16,
  pub(crate) src_ip: Option<IpAddr>,
  pub(crate) pool_src_ip: Option<IpAddr>,
  pub(crate) tls_mode: PoolTlsMode,
  pub(crate) sender: &'a str,
  pub(crate) sender_domain: &'a str,
  pub(crate) rcpt_li: &'a [String],
  pub(crate) payload: &'a PreparedPayload<'a>,
  pub(crate) dane_tls: Option<&'a SharedCfg<ClientConfig>>,
  pub(crate) allow_pool: bool,
}

pub(crate) struct FailInfo {
  pub(crate) mx_host: String,
  pub(crate) src_ip: Option<IpAddr>,
  pub(crate) code: u16,
  pub(crate) msg: String,
  pub(crate) stage: FailStage,
  pub(crate) transport_err: bool,
}

pub(crate) enum StreamAttempt {
  Final(Vec<RcptSendResult>),
  RetryNextMx(FailInfo),
}

pub(crate) enum PooledOutcome {
  Done(StreamAttempt),
  Stale,
}

/// Shared execution context passed into client wire-transaction helpers.
pub(crate) struct TxCtx<'a, D: TcpDriver, O: SmtpOutboundSpi>
where
  D::Sock: AsKtlsFd,
{
  pub(crate) cfg: &'a SmtpClientCfg,
  pub(crate) outbound: &'a O,
  pub(crate) tls_cfg: &'a SharedCfg<ClientConfig>,
  pub(crate) pool: &'a RefCell<ClientPool<D>>,
}

#[inline]
pub(crate) fn now_ns() -> Result<u64> {
  Ok(hio_exec::try_now_ns()?)
}

fn mark_tls_broken_now<D: TcpDriver, O: SmtpOutboundSpi>(
  ctx: &TxCtx<'_, D, O>,
  req: &DeliveryReq<'_>,
) -> Result<()>
where
  D::Sock: AsKtlsFd,
{
  let now = now_ns()?;
  ctx
    .pool
    .borrow_mut()
    .mark_tls_broken(req.mx_host, req.port, now);
  Ok(())
}

/// Resets a pooled connection with `RSET` and executes one delivery transaction.
pub(crate) async fn deliver_on_pooled<D: TcpDriver, O: SmtpOutboundSpi>(
  ctx: &TxCtx<'_, D, O>,
  mut pooled: PooledConn<D>,
  req: &DeliveryReq<'_>,
) -> Result<PooledOutcome>
where
  D::Sock: AsKtlsFd,
{
  pooled.conn.set_io_timeout(ctx.cfg.timeouts.rset);
  if pooled.conn.write_all(b"RSET\r\n").await.is_err() {
    return Ok(PooledOutcome::Stale);
  }
  let Ok((rset_code, _)) = pooled.conn.read_reply().await else {
    return Ok(PooledOutcome::Stale);
  };
  if rset_code >= 400 {
    if rset_code != 421 {
      let _ = pooled.conn.write_all(b"QUIT\r\n").await;
    }
    return Ok(PooledOutcome::Stale);
  }
  let next_cnt = pooled.delivery_cnt.saturating_add(1);
  match deliver_transaction(ctx, pooled.conn, pooled.caps, next_cnt, req).await? {
    StreamAttempt::RetryNextMx(info)
      if info.stage != FailStage::DataDot && (info.transport_err || info.code == 421) =>
    {
      Ok(PooledOutcome::Stale)
    }
    other => Ok(PooledOutcome::Done(other)),
  }
}

/// Executes banner, `EHLO`, optional `STARTTLS`, and one transaction on a fresh connection.
pub(crate) async fn deliver_on_fresh<D: TcpDriver, O: SmtpOutboundSpi>(
  ctx: &TxCtx<'_, D, O>,
  mut conn: BufferedConn<D>,
  req: &DeliveryReq<'_>,
) -> Result<StreamAttempt>
where
  D::Sock: AsKtlsFd,
{
  conn.set_io_timeout(ctx.cfg.timeouts.banner);
  let (greet_code, greet_msg) = match conn.read_reply().await {
    Ok(pair) => pair,
    Err(err) => return Ok(retry_err(req, FailStage::Banner, &err)),
  };
  if greet_code >= 500 {
    let _ = conn.write_all(b"QUIT\r\n").await;
    return Ok(StreamAttempt::Final(fill_outcome_li(
      req.rcpt_li,
      req.mx_host,
      req.src_ip,
      greet_code,
      &greet_msg,
      FailStage::Banner,
    )));
  }
  if greet_code >= 400 {
    let _ = conn.write_all(b"QUIT\r\n").await;
    return Ok(retry_code(req, greet_code, &greet_msg, FailStage::Banner));
  }

  let lookup_ip = req.src_ip.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
  let helo = match ctx.outbound.helo_host(lookup_ip, req.sender_domain).await {
    Ok(host) => host,
    Err(err) => {
      return Ok(StreamAttempt::Final(fill_temp_fail_stage(
        req.rcpt_li,
        req.mx_host,
        req.src_ip,
        451,
        SmtpError::Spi(err.to_string()).to_string(),
        FailStage::Ehlo,
      )));
    }
  };
  let sanitized_helo = sanitize_reply_msg(&helo);
  let clean_helo = sanitized_helo.trim();
  if clean_helo.is_empty() || clean_helo.chars().any(char::is_whitespace) {
    return Ok(StreamAttempt::Final(fill_temp_fail_stage(
      req.rcpt_li,
      req.mx_host,
      req.src_ip,
      451,
      "invalid local EHLO hostname".to_owned(),
      FailStage::Ehlo,
    )));
  }
  let ehlo_cmd = format!("EHLO {clean_helo}\r\n");

  conn.set_io_timeout(ctx.cfg.timeouts.ehlo);
  if let Err(err) = conn.write_all(ehlo_cmd.as_bytes()).await {
    return Ok(retry_err(req, FailStage::Ehlo, &err));
  }
  let (ehlo_code, ehlo_text) = match conn.read_reply().await {
    Ok(pair) => pair,
    Err(err) => return Ok(retry_err(req, FailStage::Ehlo, &err)),
  };

  let must_tls = ctx.cfg.require_tls || req.dane_tls.is_some();
  let mut caps = if (200..300).contains(&ehlo_code) {
    let parsed = parse_ehlo_caps(&ehlo_text);
    let now = now_ns()?;
    ctx
      .pool
      .borrow_mut()
      .record_ehlo(req.mx_host, req.port, false, parsed, now);
    parsed
  } else if matches!(ehlo_code, 500 | 502 | 504) && !must_tls {
    let helo_cmd = format!("HELO {clean_helo}\r\n");
    if let Err(err) = conn.write_all(helo_cmd.as_bytes()).await {
      return Ok(retry_err(req, FailStage::Ehlo, &err));
    }
    let (helo_code, helo_msg) = match conn.read_reply().await {
      Ok(pair) => pair,
      Err(err) => return Ok(retry_err(req, FailStage::Ehlo, &err)),
    };
    if helo_code >= 500 {
      let _ = conn.write_all(b"QUIT\r\n").await;
      return Ok(StreamAttempt::Final(fill_outcome_li(
        req.rcpt_li,
        req.mx_host,
        req.src_ip,
        helo_code,
        &helo_msg,
        FailStage::Ehlo,
      )));
    }
    if helo_code >= 400 {
      let _ = conn.write_all(b"QUIT\r\n").await;
      return Ok(retry_code(req, helo_code, &helo_msg, FailStage::Ehlo));
    }
    EhloCaps::default()
  } else if ehlo_code >= 500 {
    let _ = conn.write_all(b"QUIT\r\n").await;
    return Ok(StreamAttempt::Final(fill_outcome_li(
      req.rcpt_li,
      req.mx_host,
      req.src_ip,
      ehlo_code,
      &ehlo_text,
      FailStage::Ehlo,
    )));
  } else {
    let _ = conn.write_all(b"QUIT\r\n").await;
    return Ok(retry_code(req, ehlo_code, &ehlo_text, FailStage::Ehlo));
  };

  let skip_tls = if must_tls {
    false
  } else {
    let now = now_ns()?;
    ctx
      .pool
      .borrow_mut()
      .is_tls_broken(req.mx_host, req.port, now)
  };

  if caps.starttls && !skip_tls {
    conn.set_io_timeout(ctx.cfg.timeouts.starttls);
    if let Err(err) = conn.write_all(b"STARTTLS\r\n").await {
      if !must_tls {
        mark_tls_broken_now(ctx, req)?;
      }
      return Ok(retry_err(req, FailStage::StartTls, &err));
    }
    let (tls_code, tls_msg) = match conn.read_reply().await {
      Ok(pair) => pair,
      Err(err) => {
        if !must_tls {
          mark_tls_broken_now(ctx, req)?;
        }
        return Ok(retry_err(req, FailStage::StartTls, &err));
      }
    };
    if tls_code == 220 {
      let tls_cfg = req.dane_tls.unwrap_or(ctx.tls_cfg);
      if let Err(err) = conn.upgrade_client_tls(req.mx_host, tls_cfg).await {
        if !must_tls {
          mark_tls_broken_now(ctx, req)?;
        }
        return Ok(retry_err(req, FailStage::StartTls, &err));
      }
      conn.set_io_timeout(ctx.cfg.timeouts.ehlo);
      if let Err(err) = conn.write_all(ehlo_cmd.as_bytes()).await {
        if !must_tls {
          mark_tls_broken_now(ctx, req)?;
        }
        return Ok(retry_err(req, FailStage::StartTls, &err));
      }
      let (re_code, re_msg) = match conn.read_reply().await {
        Ok(pair) => pair,
        Err(err) => {
          if !must_tls {
            mark_tls_broken_now(ctx, req)?;
          }
          return Ok(retry_err(req, FailStage::StartTls, &err));
        }
      };
      if re_code >= 400 {
        if !must_tls {
          mark_tls_broken_now(ctx, req)?;
        }
        return Ok(retry_code(req, re_code, &re_msg, FailStage::StartTls));
      }
      caps = parse_ehlo_caps(&re_msg);
      let now = now_ns()?;
      ctx
        .pool
        .borrow_mut()
        .record_ehlo(req.mx_host, req.port, true, caps, now);
    } else if must_tls {
      return Ok(retry_code(
        req,
        tls_code,
        &format!("STARTTLS rejected: {tls_msg}"),
        FailStage::StartTls,
      ));
    } else {
      mark_tls_broken_now(ctx, req)?;
    }
  } else if must_tls {
    return Ok(retry_code(
      req,
      451,
      "peer did not advertise required STARTTLS",
      FailStage::StartTls,
    ));
  }

  deliver_transaction(ctx, conn, caps, 1, req).await
}

/// Executes `MAIL FROM`, `RCPT TO`, `DATA`, and final dot termination on a ready connection.
async fn deliver_transaction<D: TcpDriver, O: SmtpOutboundSpi>(
  ctx: &TxCtx<'_, D, O>,
  mut conn: BufferedConn<D>,
  caps: EhloCaps,
  delivery_cnt: u16,
  req: &DeliveryReq<'_>,
) -> Result<StreamAttempt>
where
  D::Sock: AsKtlsFd,
{
  if !req.sender.is_empty() && !is_valid_mailbox(req.sender) {
    return Err(SmtpError::InvalidAddr(req.sender.to_owned()));
  }
  for rcpt in req.rcpt_li {
    if !rcpt.eq_ignore_ascii_case("postmaster") && !is_valid_mailbox(rcpt) {
      return Err(SmtpError::InvalidAddr(rcpt.clone()));
    }
  }
  conn.set_io_timeout(ctx.cfg.timeouts.command);
  let total_len = req.payload.total_len();
  if let Some(limit) = caps.size_limit
    && limit > 0
    && total_len > limit
  {
    finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
    return Ok(StreamAttempt::Final(fill_outcome_li(
      req.rcpt_li,
      req.mx_host,
      req.src_ip,
      552,
      "message size exceeds remote server limit",
      FailStage::MailFrom,
    )));
  }

  let mut mail_cmd = format!("MAIL FROM:<{}>", sanitize_reply_msg(req.sender));
  if caps.size_limit.is_some() {
    mail_cmd.push_str(&format!(" SIZE={total_len}"));
  }
  if caps.eight_bit_mime && !req.payload.is_ascii() {
    mail_cmd.push_str(" BODY=8BITMIME");
  }
  mail_cmd.push_str("\r\n");
  if let Err(err) = conn.write_all(mail_cmd.as_bytes()).await {
    return Ok(retry_err(req, FailStage::MailFrom, &err));
  }
  let (mail_code, mail_msg) = match conn.read_reply().await {
    Ok(pair) => pair,
    Err(err) => return Ok(retry_err(req, FailStage::MailFrom, &err)),
  };
  if mail_code >= 500 {
    finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
    return Ok(StreamAttempt::Final(fill_outcome_li(
      req.rcpt_li,
      req.mx_host,
      req.src_ip,
      mail_code,
      &mail_msg,
      FailStage::MailFrom,
    )));
  }
  if mail_code >= 400 {
    if mail_code != 421 {
      finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
    }
    return Ok(retry_code(req, mail_code, &mail_msg, FailStage::MailFrom));
  }

  let mut result_li: Vec<RcptSendResult> = Vec::with_capacity(req.rcpt_li.len());
  let mut accepted_idx_li: Vec<usize> = Vec::with_capacity(req.rcpt_li.len());

  for rcpt in req.rcpt_li {
    let rcpt_cmd = format!("RCPT TO:<{}>\r\n", sanitize_reply_msg(rcpt));
    if let Err(err) = conn.write_all(rcpt_cmd.as_bytes()).await {
      return Ok(retry_err(req, FailStage::RcptTo, &err));
    }
    let (code, msg) = match conn.read_reply().await {
      Ok(pair) => pair,
      Err(err) => return Ok(retry_err(req, FailStage::RcptTo, &err)),
    };
    if code == 421 {
      return Ok(retry_code(req, 421, &msg, FailStage::RcptTo));
    }
    if (200..300).contains(&code) {
      accepted_idx_li.push(result_li.len());
      result_li.push(RcptSendResult {
        rcpt: rcpt.clone(),
        outcome: make_outcome(
          req.mx_host,
          req.src_ip,
          451,
          "DATA not completed",
          FailStage::Data,
        ),
      });
    } else {
      result_li.push(RcptSendResult {
        rcpt: rcpt.clone(),
        outcome: make_outcome(req.mx_host, req.src_ip, code, &msg, FailStage::RcptTo),
      });
    }
  }

  if accepted_idx_li.is_empty() {
    let all_temp = result_li
      .iter()
      .all(|item| matches!(item.outcome, SendOutcome::TempFail { .. }));
    finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
    if all_temp
      && let Some(SendOutcome::TempFail { code, msg, .. }) =
        result_li.first().map(|item| &item.outcome)
    {
      return Ok(retry_code(req, *code, msg, FailStage::RcptTo));
    }
    return Ok(StreamAttempt::Final(result_li));
  }

  if let Err(err) = conn.write_all(b"DATA\r\n").await {
    return Ok(retry_err(req, FailStage::Data, &err));
  }
  let (data_code, data_msg) = match conn.read_reply().await {
    Ok(pair) => pair,
    Err(err) => return Ok(retry_err(req, FailStage::Data, &err)),
  };
  if data_code != 354 {
    if data_code < 500 {
      if data_code != 421 {
        finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
      }
      return Ok(retry_code(req, data_code, &data_msg, FailStage::Data));
    }
    finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
    for idx in accepted_idx_li {
      result_li[idx].outcome = make_outcome(
        req.mx_host,
        req.src_ip,
        data_code,
        &data_msg,
        FailStage::Data,
      );
    }
    return Ok(StreamAttempt::Final(result_li));
  }

  let mut stuffer = match stream_dot_body(&mut conn, req.payload).await {
    Ok(stuffer) => stuffer,
    Err(err) => return Ok(retry_err(req, FailStage::Data, &err)),
  };

  let mut end_buf = Vec::with_capacity(8);
  stuffer.finish(&mut end_buf);
  conn.set_io_timeout(ctx.cfg.timeouts.data_dot);
  if let Err(err) = conn.write_all(&end_buf).await {
    let msg = format!("ambiguous DATA termination outcome: {err}");
    for idx in accepted_idx_li {
      result_li[idx].outcome = make_outcome(req.mx_host, req.src_ip, 451, &msg, FailStage::DataDot);
    }
    return Ok(StreamAttempt::Final(result_li));
  }
  let (final_code, final_msg) = match conn.read_reply().await {
    Ok(pair) => pair,
    Err(err) => {
      let msg = format!("ambiguous DATA termination outcome: {err}");
      for idx in accepted_idx_li {
        result_li[idx].outcome =
          make_outcome(req.mx_host, req.src_ip, 451, &msg, FailStage::DataDot);
      }
      return Ok(StreamAttempt::Final(result_li));
    }
  };

  if final_code != 421 {
    finish_clean_conn(ctx, conn, caps, delivery_cnt, req).await?;
  }
  for idx in accepted_idx_li {
    result_li[idx].outcome = make_outcome(
      req.mx_host,
      req.src_ip,
      final_code,
      &final_msg,
      FailStage::DataDot,
    );
  }
  Ok(StreamAttempt::Final(result_li))
}

/// Either returns a healthy connection to the pool or sends `QUIT` and drops it.
async fn finish_clean_conn<D: TcpDriver, O: SmtpOutboundSpi>(
  ctx: &TxCtx<'_, D, O>,
  mut conn: BufferedConn<D>,
  caps: EhloCaps,
  delivery_cnt: u16,
  req: &DeliveryReq<'_>,
) -> Result<()>
where
  D::Sock: AsKtlsFd,
{
  if req.allow_pool
    && ctx.cfg.max_pool_conn > 0
    && ctx.cfg.max_deliveries_per_conn > 1
    && delivery_cnt < ctx.cfg.max_deliveries_per_conn
    && !ctx.cfg.timeouts.idle.is_zero()
    && (conn.is_tls() || !caps.starttls)
  {
    let key = PoolKey::new(req.mx_host, req.port, req.pool_src_ip, req.tls_mode);
    let entry = PooledConn {
      conn,
      local_src_ip: req.src_ip,
      caps,
      delivery_cnt,
      last_used_ns: 0,
    };
    let now = now_ns()?;
    ctx.pool.borrow_mut().put(key, entry, now);
  } else {
    conn.set_io_timeout(ctx.cfg.timeouts.command);
    let _ = conn.write_all(b"QUIT\r\n").await;
  }
  Ok(())
}

fn retry_err(req: &DeliveryReq<'_>, stage: FailStage, err: &SmtpError) -> StreamAttempt {
  let code = match err {
    SmtpError::TempFail { code, .. } => *code,
    _ => 451,
  };
  StreamAttempt::RetryNextMx(FailInfo {
    mx_host: req.mx_host.to_owned(),
    src_ip: req.src_ip,
    code,
    msg: err.to_string(),
    stage,
    transport_err: true,
  })
}

fn retry_code(req: &DeliveryReq<'_>, code: u16, msg: &str, stage: FailStage) -> StreamAttempt {
  StreamAttempt::RetryNextMx(FailInfo {
    mx_host: req.mx_host.to_owned(),
    src_ip: req.src_ip,
    code,
    msg: msg.to_owned(),
    stage,
    transport_err: false,
  })
}

/// Streams `payload` body chunks through [`DotStuffer`] without emitting the final terminator.
async fn stream_dot_body<D: TcpDriver>(
  conn: &mut BufferedConn<D>,
  payload: &PreparedPayload<'_>,
) -> Result<DotStuffer>
where
  D::Sock: AsKtlsFd,
{
  let mut stuffer = DotStuffer::new();
  let mut out = Vec::with_capacity(SEND_CHUNK_BYTE + 64);
  match payload {
    PreparedPayload::Borrowed(body) => {
      for part in body.chunks(SEND_CHUNK_BYTE) {
        out.clear();
        stuffer.push(part, &mut out);
        if !out.is_empty() {
          conn.write_all(&out).await?;
        }
      }
    }
    PreparedPayload::Signed { header, body } => {
      for part in header
        .chunks(SEND_CHUNK_BYTE)
        .chain(body.chunks(SEND_CHUNK_BYTE))
      {
        out.clear();
        stuffer.push(part, &mut out);
        if !out.is_empty() {
          conn.write_all(&out).await?;
        }
      }
    }
  }
  Ok(stuffer)
}

fn make_outcome(
  mx_host: &str,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: &str,
  stage: FailStage,
) -> SendOutcome {
  if (200..300).contains(&code) {
    SendOutcome::Delivered {
      mx_host: mx_host.to_owned(),
      src_ip,
      code,
      msg: msg.to_owned(),
    }
  } else if code >= 500 {
    SendOutcome::PermFail {
      mx_host: mx_host.to_owned(),
      src_ip,
      code,
      msg: msg.to_owned(),
    }
  } else {
    SendOutcome::TempFail {
      mx_host: mx_host.to_owned(),
      src_ip,
      code,
      msg: msg.to_owned(),
      stage,
    }
  }
}

pub(crate) fn fill_outcome_li(
  rcpt_li: &[String],
  mx_host: &str,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: &str,
  stage: FailStage,
) -> Vec<RcptSendResult> {
  rcpt_li
    .iter()
    .map(|rcpt| RcptSendResult {
      rcpt: rcpt.clone(),
      outcome: make_outcome(mx_host, src_ip, code, msg, stage),
    })
    .collect()
}

pub(crate) fn fill_perm_fail(
  rcpt_li: &[String],
  mx_host: &str,
  code: u16,
  msg: String,
) -> Vec<RcptSendResult> {
  fill_outcome_li(
    rcpt_li,
    mx_host,
    None,
    code.max(500),
    &msg,
    FailStage::Other,
  )
}

pub(crate) fn fill_temp_fail_stage(
  rcpt_li: &[String],
  mx_host: &str,
  src_ip: Option<IpAddr>,
  code: u16,
  msg: String,
  stage: FailStage,
) -> Vec<RcptSendResult> {
  let clamped = if (400..500).contains(&code) {
    code
  } else {
    451
  };
  fill_outcome_li(rcpt_li, mx_host, src_ip, clamped, &msg, stage)
}
