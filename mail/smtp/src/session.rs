//! SMTP session state machines and streaming `DATA` dot-unstuffing.

use std::net::SocketAddr;

#[cfg(feature = "send")]
use hio_exec::sleep;
use hio_trait::{AsKtlsFd, TcpDriver};
use mime_stream::{DotStep, DotUnstuffer};

#[cfg(feature = "recv")]
use crate::spi::{RouteDecision, SmtpRouteSpi};
use crate::{
  error::{Result, SmtpError},
  io::BufferedConn,
  proto::{
    MailParamErr, SmtpServerCfg, format_reply_line, has_rcpt_params, normalize_deliver_err_code,
    parse_envelope_addr, parse_mail_params, sanitize_reply_msg,
  },
  spi::SmtpDeliverSpi,
};
#[cfg(feature = "send")]
use crate::{
  proto::{decode_auth_plain, decode_b64_raw, is_auth_allowed},
  spi::SmtpAuthSpi,
};
#[cfg(any(feature = "recv", feature = "send"))]
use crate::{
  proto::{normalize_perm_code, normalize_temp_code},
  spi::EnvelopeVerdict,
};

/// Extra bytes drained past `max_msg_byte` so the client can read the `552` reply.
const OVERFLOW_DRAIN_CAP: usize = 4 * 1024 * 1024;
/// Base64 prompt for `AUTH LOGIN` username (`"Username:"`).
#[cfg(feature = "send")]
const AUTH_LOGIN_USER: &[u8] = b"334 VXNlcm5hbWU6\r\n";
/// Base64 prompt for `AUTH LOGIN` password (`"Password:"`).
#[cfg(feature = "send")]
const AUTH_LOGIN_PASS: &[u8] = b"334 UGFzc3dvcmQ6\r\n";

/// Advances the consecutive bad-command counter and queues `421` on threshold exhaustion.
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) fn bump_bad_cmd(bad_cmd_cnt: &mut u32, max_bad: u32, reply_buf: &mut Vec<u8>) -> bool {
  *bad_cmd_cnt = bad_cmd_cnt.saturating_add(1);
  if max_bad > 0 && *bad_cmd_cnt >= max_bad {
    reply_buf.extend_from_slice(b"421 4.7.0 Too many errors, closing connection\r\n");
    true
  } else {
    false
  }
}

/// Reads the next SMTP command line or rejects invalid line endings with `500 5.5.2`.
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) async fn read_cmd_or_reject<D: TcpDriver>(
  conn: &mut BufferedConn<D>,
  line_buf: &mut String,
) -> Result<bool>
where
  D::Sock: AsKtlsFd,
{
  match conn.read_cmd_line_into(line_buf).await {
    Ok(ok) => Ok(ok),
    Err(SmtpError::Protocol(reason)) => {
      let _ = conn
        .write_all(b"500 5.5.2 Syntax error; invalid line ending\r\n")
        .await;
      Err(SmtpError::Protocol(reason))
    }
    Err(err) => Err(err),
  }
}

/// Active envelope state for inbound port-25 sessions.
#[cfg(feature = "recv")]
pub(crate) struct InboundState<Ctx> {
  pub(crate) ehlo: Option<String>,
  pub(crate) sender: Option<String>,
  pub(crate) rcpt_li: Vec<(String, Ctx)>,
}

#[cfg(feature = "recv")]
impl<Ctx> InboundState<Ctx> {
  pub(crate) fn new() -> Self {
    Self {
      ehlo: None,
      sender: None,
      rcpt_li: Vec::new(),
    }
  }

  pub(crate) fn reset_tx(&mut self) {
    self.sender = None;
    self.rcpt_li.clear();
  }

  pub(crate) fn reset_all(&mut self) {
    self.ehlo = None;
    self.reset_tx();
  }
}

/// Active authentication and envelope state for submission sessions.
#[cfg(feature = "send")]
pub(crate) struct SubmitState<P> {
  pub(crate) peer: SocketAddr,
  pub(crate) ehlo: Option<String>,
  pub(crate) principal: Option<P>,
  pub(crate) sender: Option<String>,
  pub(crate) rcpt_li: Vec<String>,
  pub(crate) auth_fail_cnt: u32,
}

#[cfg(feature = "send")]
impl<P> SubmitState<P> {
  pub(crate) fn new(peer: SocketAddr) -> Self {
    Self {
      peer,
      ehlo: None,
      principal: None,
      sender: None,
      rcpt_li: Vec::new(),
      auth_fail_cnt: 0,
    }
  }

  pub(crate) fn reset_tx(&mut self) {
    self.sender = None;
    self.rcpt_li.clear();
  }

  pub(crate) fn reset_all(&mut self) {
    self.ehlo = None;
    self.principal = None;
    self.reset_tx();
  }
}

/// Handles `MAIL FROM` for inbound port-25 sessions.
///
/// Returns `true` when the command carried valid syntax/accepted state.
#[cfg(feature = "recv")]
pub(crate) async fn handle_inbound_mail<R: SmtpRouteSpi>(
  cfg: &SmtpServerCfg,
  peer: SocketAddr,
  arg: &str,
  state: &mut InboundState<R::RouteCtx>,
  route: &R,
  out: &mut Vec<u8>,
) -> bool {
  let Some(ehlo) = state.ehlo.as_deref() else {
    out.extend_from_slice(b"503 5.5.1 Send EHLO/HELO first\r\n");
    return false;
  };
  let Some(sender) = parse_envelope_addr(arg, "FROM", true) else {
    out.extend_from_slice(b"501 5.1.7 Bad sender address syntax\r\n");
    return false;
  };
  match parse_mail_params(arg, cfg.max_msg_byte) {
    Ok(_) => {}
    Err(MailParamErr::BadSyntax) => {
      out.extend_from_slice(b"501 5.5.4 Invalid MAIL parameter syntax\r\n");
      return false;
    }
    Err(MailParamErr::MsgTooLarge) => {
      out.extend_from_slice(b"552 5.3.4 Message size exceeds fixed limit\r\n");
      return false;
    }
    Err(MailParamErr::UnsupportedParam) => {
      out.extend_from_slice(b"555 5.5.4 Unsupported MAIL parameter\r\n");
      return false;
    }
  }
  match route.check_mail_from(peer, ehlo, &sender).await {
    Ok(EnvelopeVerdict::Accept) => {
      state.sender = Some(sender);
      state.rcpt_li.clear();
      out.extend_from_slice(b"250 2.1.0 OK\r\n");
      true
    }
    Ok(EnvelopeVerdict::TempFail { code, msg }) => {
      let reply = format_reply_line(normalize_temp_code(code), &msg);
      out.extend_from_slice(&reply);
      true
    }
    Ok(EnvelopeVerdict::PermFail { code, msg }) => {
      let reply = format_reply_line(normalize_perm_code(code), &msg);
      out.extend_from_slice(&reply);
      true
    }
    Err(err) => {
      let reply = format_reply_line(
        451,
        &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
      true
    }
  }
}

/// Handles `RCPT TO` for inbound port-25 sessions.
#[cfg(feature = "recv")]
pub(crate) async fn handle_inbound_rcpt<R: SmtpRouteSpi>(
  cfg: &SmtpServerCfg,
  peer: SocketAddr,
  arg: &str,
  state: &mut InboundState<R::RouteCtx>,
  route: &R,
  out: &mut Vec<u8>,
) -> bool {
  let Some(sender) = state.sender.as_deref() else {
    out.extend_from_slice(b"503 5.5.1 Need MAIL command\r\n");
    return false;
  };
  if state.rcpt_li.len() >= cfg.max_rcpt_cnt {
    out.extend_from_slice(b"452 4.5.3 Too many recipients\r\n");
    return false;
  }
  let Some(rcpt) = parse_envelope_addr(arg, "TO", false) else {
    out.extend_from_slice(b"501 5.1.3 Bad recipient address syntax\r\n");
    return false;
  };
  if has_rcpt_params(arg) {
    out.extend_from_slice(b"555 5.5.4 Unsupported RCPT parameter\r\n");
    return false;
  }
  let ehlo = state.ehlo.as_deref().unwrap_or("");
  match route.check_rcpt_to(peer, ehlo, sender, &rcpt).await {
    Ok(RouteDecision::Accept(ctx)) => {
      state.rcpt_li.push((rcpt, ctx));
      out.extend_from_slice(b"250 2.1.5 OK\r\n");
      true
    }
    Ok(RouteDecision::TempFail { code, msg }) => {
      let reply = format_reply_line(normalize_temp_code(code), &msg);
      out.extend_from_slice(&reply);
      true
    }
    Ok(RouteDecision::PermFail { code, msg }) => {
      let reply = format_reply_line(normalize_perm_code(code), &msg);
      out.extend_from_slice(&reply);
      true
    }
    Err(err) => {
      let reply = format_reply_line(
        451,
        &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
      true
    }
  }
}

/// Action returned by [`handle_submit_auth`].
#[cfg(feature = "send")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AuthStep {
  /// Authentication command succeeded (`bad_cmd` may reset).
  Accepted,
  /// Command failed validation or credentials; keep session open.
  Rejected { syntax_err: bool },
  /// Session exceeded per-connection failure threshold; reply already queued, close after flush.
  CloseSession,
}

/// Handles `AUTH PLAIN` and `AUTH LOGIN` for submission sessions.
#[cfg(feature = "send")]
pub(crate) async fn handle_submit_auth<D: TcpDriver, A: SmtpAuthSpi>(
  cfg: &SmtpServerCfg,
  arg: &str,
  conn: &mut BufferedConn<D>,
  state: &mut SubmitState<A::Principal>,
  auth: &A,
  out: &mut Vec<u8>,
) -> Result<AuthStep>
where
  D::Sock: AsKtlsFd,
{
  if state.ehlo.is_none() {
    out.extend_from_slice(b"503 5.5.1 Send EHLO/HELO first\r\n");
    return Ok(AuthStep::Rejected { syntax_err: true });
  }
  if !is_auth_allowed(cfg.role, conn.is_tls()) {
    out.extend_from_slice(
      b"538 5.7.11 Encryption required for requested authentication mechanism\r\n",
    );
    return Ok(AuthStep::Rejected { syntax_err: true });
  }
  if state.principal.is_some() {
    out.extend_from_slice(b"503 5.5.1 Already authenticated\r\n");
    return Ok(AuthStep::Rejected { syntax_err: true });
  }
  let mut part_li = arg.split_ascii_whitespace();
  let Some(mech) = part_li.next() else {
    out.extend_from_slice(b"501 5.5.4 Missing AUTH mechanism\r\n");
    return Ok(AuthStep::Rejected { syntax_err: true });
  };
  let init_resp = part_li.next();
  if part_li.next().is_some() {
    out.extend_from_slice(b"501 5.5.4 Syntax error in AUTH arguments\r\n");
    return Ok(AuthStep::Rejected { syntax_err: true });
  }
  let cred = if mech.eq_ignore_ascii_case("PLAIN") {
    let mut line_buf = String::new();
    let token = match init_resp {
      Some(tok) => tok,
      None => {
        conn.write_all(b"334 \r\n").await?;
        if !conn.read_cmd_line_into(&mut line_buf).await? {
          return Err(SmtpError::Closed);
        }
        if conn.has_buffered_byte() {
          out.extend_from_slice(b"501 5.5.2 Pipelining not permitted with AUTH\r\n");
          return Ok(AuthStep::Rejected { syntax_err: true });
        }
        line_buf.trim()
      }
    };
    if token == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(AuthStep::Rejected { syntax_err: false });
    }
    let Some((user, pass)) = decode_auth_plain(token) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH PLAIN payload\r\n");
      return Ok(AuthStep::Rejected { syntax_err: true });
    };
    (user, pass)
  } else if mech.eq_ignore_ascii_case("LOGIN") {
    let mut line_buf = String::new();
    let user_b64 = match init_resp {
      Some(tok) => tok,
      None => {
        conn.write_all(AUTH_LOGIN_USER).await?;
        if !conn.read_cmd_line_into(&mut line_buf).await? {
          return Err(SmtpError::Closed);
        }
        if conn.has_buffered_byte() {
          out.extend_from_slice(b"501 5.5.2 Pipelining not permitted with AUTH\r\n");
          return Ok(AuthStep::Rejected { syntax_err: true });
        }
        line_buf.trim()
      }
    };
    if user_b64 == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(AuthStep::Rejected { syntax_err: false });
    }
    let Some(user_byte) = decode_b64_raw(user_b64) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH LOGIN username\r\n");
      return Ok(AuthStep::Rejected { syntax_err: true });
    };
    let Ok(user) = String::from_utf8(user_byte) else {
      out.extend_from_slice(b"501 5.5.2 Invalid UTF-8 username\r\n");
      return Ok(AuthStep::Rejected { syntax_err: true });
    };
    conn.write_all(AUTH_LOGIN_PASS).await?;
    if !conn.read_cmd_line_into(&mut line_buf).await? {
      return Err(SmtpError::Closed);
    }
    if conn.has_buffered_byte() {
      out.extend_from_slice(b"501 5.5.2 Pipelining not permitted with AUTH\r\n");
      return Ok(AuthStep::Rejected { syntax_err: true });
    }
    let pass_b64 = line_buf.trim();
    if pass_b64 == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(AuthStep::Rejected { syntax_err: false });
    }
    let Some(pass) = decode_b64_raw(pass_b64) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH LOGIN password\r\n");
      return Ok(AuthStep::Rejected { syntax_err: true });
    };
    (user, pass)
  } else {
    out.extend_from_slice(b"504 5.5.4 Unrecognized authentication type\r\n");
    return Ok(AuthStep::Rejected { syntax_err: true });
  };

  let client_ip = state.peer.ip().to_string();
  match auth.verify(&client_ip, &cred.0, &cred.1).await {
    Ok(Some(principal)) => {
      state.principal = Some(principal);
      out.extend_from_slice(b"235 2.7.0 Authentication successful\r\n");
      Ok(AuthStep::Accepted)
    }
    Ok(None) => {
      state.auth_fail_cnt = state.auth_fail_cnt.saturating_add(1);
      if !cfg.auth_fail_delay.is_zero() {
        sleep(cfg.auth_fail_delay).await;
      }
      if cfg.max_auth_fail > 0 && state.auth_fail_cnt >= cfg.max_auth_fail {
        out.extend_from_slice(b"455 4.3.0 Too many failed authentication attempts\r\n");
        Ok(AuthStep::CloseSession)
      } else {
        out.extend_from_slice(b"535 5.7.8 Authentication credentials invalid\r\n");
        Ok(AuthStep::Rejected { syntax_err: false })
      }
    }
    Err(err) => {
      let reply = format_reply_line(
        454,
        &format!("4.7.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
      Ok(AuthStep::Rejected { syntax_err: false })
    }
  }
}

/// Handles `MAIL FROM` for submission sessions.
#[cfg(feature = "send")]
pub(crate) async fn handle_submit_mail<Del: SmtpDeliverSpi>(
  cfg: &SmtpServerCfg,
  arg: &str,
  tls_active: bool,
  state: &mut SubmitState<Del::Principal>,
  deliver: &Del,
  out: &mut Vec<u8>,
) -> bool {
  let Some(ehlo) = state.ehlo.as_deref() else {
    out.extend_from_slice(b"503 5.5.1 Send EHLO/HELO first\r\n");
    return false;
  };
  if !tls_active {
    out.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
    return false;
  }
  let Some(principal) = state.principal.as_ref() else {
    out.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
    return false;
  };
  let Some(sender) = parse_envelope_addr(arg, "FROM", false) else {
    out.extend_from_slice(b"501 5.1.7 Bad sender address syntax\r\n");
    return false;
  };
  match parse_mail_params(arg, cfg.max_msg_byte) {
    Ok(_) => {}
    Err(MailParamErr::BadSyntax) => {
      out.extend_from_slice(b"501 5.5.4 Invalid MAIL parameter syntax\r\n");
      return false;
    }
    Err(MailParamErr::MsgTooLarge) => {
      out.extend_from_slice(b"552 5.3.4 Message size exceeds fixed limit\r\n");
      return false;
    }
    Err(MailParamErr::UnsupportedParam) => {
      out.extend_from_slice(b"555 5.5.4 Unsupported MAIL parameter\r\n");
      return false;
    }
  }
  match deliver
    .check_submit_sender(state.peer, ehlo, principal, &sender)
    .await
  {
    Ok(EnvelopeVerdict::Accept) => {
      state.sender = Some(sender);
      state.rcpt_li.clear();
      out.extend_from_slice(b"250 2.1.0 OK\r\n");
      true
    }
    Ok(EnvelopeVerdict::TempFail { code, msg }) => {
      out.extend_from_slice(&format_reply_line(normalize_temp_code(code), &msg));
      true
    }
    Ok(EnvelopeVerdict::PermFail { code, msg }) => {
      out.extend_from_slice(&format_reply_line(normalize_perm_code(code), &msg));
      true
    }
    Err(err) => {
      out.extend_from_slice(&format_deliver_err_reply(deliver, &err));
      true
    }
  }
}

/// Handles `RCPT TO` for submission sessions.
#[cfg(feature = "send")]
pub(crate) fn handle_submit_rcpt<P>(
  cfg: &SmtpServerCfg,
  arg: &str,
  tls_active: bool,
  state: &mut SubmitState<P>,
  out: &mut Vec<u8>,
) -> bool {
  if !tls_active {
    out.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
    return false;
  }
  if state.principal.is_none() {
    out.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
    return false;
  }
  if state.sender.is_none() {
    out.extend_from_slice(b"503 5.5.1 Need MAIL command\r\n");
    return false;
  }
  if state.rcpt_li.len() >= cfg.max_rcpt_cnt {
    out.extend_from_slice(b"452 4.5.3 Too many recipients\r\n");
    return false;
  }
  let Some(rcpt) = parse_envelope_addr(arg, "TO", false) else {
    out.extend_from_slice(b"501 5.1.3 Bad recipient address syntax\r\n");
    return false;
  };
  if has_rcpt_params(arg) {
    out.extend_from_slice(b"555 5.5.4 Unsupported RCPT parameter\r\n");
    return false;
  }
  state.rcpt_li.push(rcpt);
  out.extend_from_slice(b"250 2.1.5 OK\r\n");
  true
}

pub(crate) fn format_deliver_err_reply<Del: SmtpDeliverSpi>(
  deliver: &Del,
  err: &Del::Err,
) -> Vec<u8> {
  let (code, msg) = deliver.map_deliver_err(err);
  format_reply_line(normalize_deliver_err_code(code), &msg)
}

pub(crate) async fn write_deliver_err<D: TcpDriver, Del: SmtpDeliverSpi>(
  conn: &mut BufferedConn<D>,
  deliver: &Del,
  err: &Del::Err,
) -> Result<()>
where
  D::Sock: AsKtlsFd,
{
  let reply = format_deliver_err_reply(deliver, err);
  conn.write_all(&reply).await
}

/// Streams a dot-stuffed `DATA` payload directly into [`SmtpDeliverSpi`].
pub(crate) async fn stream_data<D: TcpDriver, Del: SmtpDeliverSpi>(
  conn: &mut BufferedConn<D>,
  deliver: &Del,
  tx: Del::Tx,
  max_msg_byte: usize,
) -> Result<()>
where
  D::Sock: AsKtlsFd,
{
  conn
    .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
    .await?;

  let mut unstuffer = DotUnstuffer::new();
  let mut chunk = Vec::with_capacity(8 * 1024);
  let mut total_byte = 0usize;
  let mut drained_wire_byte = 0usize;
  let mut active_tx = Some(tx);
  let mut fail_reply: Option<Vec<u8>> = None;
  let drain_limit = max_msg_byte.saturating_add(OVERFLOW_DRAIN_CAP);

  loop {
    if !conn.has_buffered_byte() && conn.fill().await? == 0 {
      if let Some(pending_tx) = active_tx.take() {
        deliver.abort(pending_tx).await;
      }
      return Err(SmtpError::Closed);
    }

    chunk.clear();
    let step = match unstuffer.push(conn.pending(), &mut chunk) {
      Ok(step) => step,
      Err(err) => {
        if let Some(pending_tx) = active_tx.take() {
          deliver.abort(pending_tx).await;
        }
        conn
          .write_all(b"500 5.5.2 Invalid dot-stuffed stream\r\n")
          .await?;
        return Err(SmtpError::Mime(err));
      }
    };

    let (consumed, done) = match step {
      DotStep::NeedMore { consumed } => (consumed, false),
      DotStep::Done { consumed } => (consumed, true),
    };
    conn.consume(consumed);
    total_byte = total_byte.saturating_add(chunk.len());
    drained_wire_byte = drained_wire_byte.saturating_add(consumed);

    if unstuffer.smuggle_detected() && drained_wire_byte > drain_limit {
      if let Some(pending_tx) = active_tx.take() {
        deliver.abort(pending_tx).await;
      }
      conn
        .write_all(b"500 5.5.2 Invalid dot-stuffed stream\r\n")
        .await?;
      return Err(SmtpError::Mime(mime_stream::Error::InvalidDotStream));
    }

    if active_tx.is_some() {
      if total_byte > max_msg_byte {
        if let Some(pending_tx) = active_tx.take() {
          deliver.abort(pending_tx).await;
        }
        fail_reply = Some(b"552 5.3.4 Message size exceeds fixed limit\r\n".to_vec());
      } else if !chunk.is_empty()
        && let Some(tx_ref) = active_tx.as_mut()
        && let Err(err) = deliver.write_chunk(tx_ref, &chunk).await
      {
        if let Some(pending_tx) = active_tx.take() {
          deliver.abort(pending_tx).await;
        }
        fail_reply = Some(format_deliver_err_reply(deliver, &err));
      }
    } else if total_byte > drain_limit || drained_wire_byte > drain_limit {
      conn
        .write_all(b"552 5.3.4 Message size exceeds fixed limit\r\n")
        .await?;
      return Err(SmtpError::MessageTooLarge);
    }

    if done {
      break;
    }
  }

  if let Some(reply) = fail_reply {
    conn.write_all(&reply).await?;
    return Ok(());
  }
  let Some(final_tx) = active_tx.take() else {
    conn
      .write_all(b"451 4.3.0 Delivery transaction aborted\r\n")
      .await?;
    return Ok(());
  };

  match deliver.commit(final_tx).await {
    Ok(reply) => {
      let msg = if reply.msg.is_empty() {
        format!("2.0.0 OK queued as {}", sanitize_reply_msg(&reply.queue_id))
      } else {
        format!(
          "2.0.0 OK queued as {} {}",
          sanitize_reply_msg(&reply.queue_id),
          sanitize_reply_msg(&reply.msg)
        )
      };
      conn.write_all(&format_reply_line(250, &msg)).await?;
    }
    Err(err) => {
      write_deliver_err(conn, deliver, &err).await?;
    }
  }
  Ok(())
}
