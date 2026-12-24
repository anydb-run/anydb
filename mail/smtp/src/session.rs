//! SMTP session state machines and streaming `DATA` dot-unstuffing.

#[cfg(feature = "recv")]
use std::net::SocketAddr;

use hio_trait::TcpDriver;
use mime_stream::{DotStep, DotUnstuffer};

use crate::{
  error::{Result, SmtpError},
  io::BufferedConn,
  proto::{
    SmtpServerCfg, extract_size_param, format_reply_line, parse_envelope_addr, sanitize_reply_msg,
  },
  spi::SmtpDeliverSpi,
};
#[cfg(feature = "send")]
use crate::{
  proto::{decode_auth_plain, decode_b64_raw, is_auth_allowed},
  spi::SmtpAuthSpi,
};
#[cfg(feature = "recv")]
use crate::{
  proto::{normalize_perm_code, normalize_temp_code},
  spi::{EnvelopeVerdict, RouteDecision, SmtpRouteSpi},
};

/// Extra bytes drained past `max_msg_byte` so the client can read the `552` reply.
const OVERFLOW_DRAIN_CAP: usize = 4 * 1024 * 1024;
/// Base64 prompt for `AUTH LOGIN` username (`"Username:"`).
#[cfg(feature = "send")]
const AUTH_LOGIN_USER: &[u8] = b"334 VXNlcm5hbWU6\r\n";
/// Base64 prompt for `AUTH LOGIN` password (`"Password:"`).
#[cfg(feature = "send")]
const AUTH_LOGIN_PASS: &[u8] = b"334 UGFzc3dvcmQ6\r\n";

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
  pub(crate) ehlo: Option<String>,
  pub(crate) principal: Option<P>,
  pub(crate) sender: Option<String>,
  pub(crate) rcpt_li: Vec<String>,
}

#[cfg(feature = "send")]
impl<P> SubmitState<P> {
  pub(crate) fn new() -> Self {
    Self {
      ehlo: None,
      principal: None,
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
    self.principal = None;
    self.reset_tx();
  }
}

/// Handles `MAIL FROM` for inbound port-25 sessions.
#[cfg(feature = "recv")]
pub(crate) async fn handle_inbound_mail<R: SmtpRouteSpi>(
  cfg: &SmtpServerCfg,
  peer: SocketAddr,
  arg: &str,
  state: &mut InboundState<R::RouteCtx>,
  route: &R,
  out: &mut Vec<u8>,
) {
  let Some(ehlo) = state.ehlo.as_deref() else {
    out.extend_from_slice(b"503 5.5.1 Send EHLO/HELO first\r\n");
    return;
  };
  let Some(sender) = parse_envelope_addr(arg, "FROM", true) else {
    out.extend_from_slice(b"501 5.1.7 Bad sender address syntax\r\n");
    return;
  };
  if let Some(size) = extract_size_param(arg)
    && size > cfg.max_msg_byte
  {
    out.extend_from_slice(b"552 5.3.4 Message size exceeds fixed limit\r\n");
    return;
  }
  match route.check_mail_from(peer, ehlo, &sender).await {
    Ok(EnvelopeVerdict::Accept) => {
      state.sender = Some(sender);
      state.rcpt_li.clear();
      out.extend_from_slice(b"250 2.1.0 OK\r\n");
    }
    Ok(EnvelopeVerdict::TempFail { code, msg }) => {
      let reply = format_reply_line(normalize_temp_code(code), &msg);
      out.extend_from_slice(&reply);
    }
    Ok(EnvelopeVerdict::PermFail { code, msg }) => {
      let reply = format_reply_line(normalize_perm_code(code), &msg);
      out.extend_from_slice(&reply);
    }
    Err(err) => {
      let reply = format_reply_line(
        451,
        &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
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
) {
  let Some(sender) = state.sender.as_deref() else {
    out.extend_from_slice(b"503 5.5.1 Need MAIL command\r\n");
    return;
  };
  if state.rcpt_li.len() >= cfg.max_rcpt_cnt {
    out.extend_from_slice(b"452 4.5.3 Too many recipients\r\n");
    return;
  }
  let Some(rcpt) = parse_envelope_addr(arg, "TO", false) else {
    out.extend_from_slice(b"501 5.1.3 Bad recipient address syntax\r\n");
    return;
  };
  let ehlo = state.ehlo.as_deref().unwrap_or("");
  match route.check_rcpt_to(peer, ehlo, sender, &rcpt).await {
    Ok(RouteDecision::Accept(ctx)) => {
      state.rcpt_li.push((rcpt, ctx));
      out.extend_from_slice(b"250 2.1.5 OK\r\n");
    }
    Ok(RouteDecision::TempFail { code, msg }) => {
      let reply = format_reply_line(normalize_temp_code(code), &msg);
      out.extend_from_slice(&reply);
    }
    Ok(RouteDecision::PermFail { code, msg }) => {
      let reply = format_reply_line(normalize_perm_code(code), &msg);
      out.extend_from_slice(&reply);
    }
    Err(err) => {
      let reply = format_reply_line(
        451,
        &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
    }
  }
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
) -> Result<()> {
  if !is_auth_allowed(cfg.role, conn.is_tls()) {
    out.extend_from_slice(
      b"538 5.7.11 Encryption required for requested authentication mechanism\r\n",
    );
    return Ok(());
  }
  if state.principal.is_some() {
    out.extend_from_slice(b"503 5.5.1 Already authenticated\r\n");
    return Ok(());
  }
  let mut part_li = arg.split_ascii_whitespace();
  let Some(mech) = part_li.next() else {
    out.extend_from_slice(b"501 5.5.4 Missing AUTH mechanism\r\n");
    return Ok(());
  };
  let init_resp = part_li.next();
  let cred = if mech.eq_ignore_ascii_case("PLAIN") {
    let mut line_buf = String::new();
    let token = match init_resp {
      Some(tok) => tok,
      None => {
        conn.write_all(b"334 \r\n").await?;
        if !conn.read_cmd_line_into(&mut line_buf).await? {
          return Err(SmtpError::Closed);
        }
        line_buf.trim()
      }
    };
    if token == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(());
    }
    let Some((user, pass)) = decode_auth_plain(token) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH PLAIN payload\r\n");
      return Ok(());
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
        line_buf.trim()
      }
    };
    if user_b64 == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(());
    }
    let Some(user_byte) = decode_b64_raw(user_b64) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH LOGIN username\r\n");
      return Ok(());
    };
    let Ok(user) = String::from_utf8(user_byte) else {
      out.extend_from_slice(b"501 5.5.2 Invalid UTF-8 username\r\n");
      return Ok(());
    };
    conn.write_all(AUTH_LOGIN_PASS).await?;
    if !conn.read_cmd_line_into(&mut line_buf).await? {
      return Err(SmtpError::Closed);
    }
    let pass_b64 = line_buf.trim();
    if pass_b64 == "*" {
      out.extend_from_slice(b"501 5.7.0 Authentication canceled\r\n");
      return Ok(());
    }
    let Some(pass) = decode_b64_raw(pass_b64) else {
      out.extend_from_slice(b"501 5.5.2 Invalid AUTH LOGIN password\r\n");
      return Ok(());
    };
    (user, pass)
  } else {
    out.extend_from_slice(b"504 5.5.4 Unrecognized authentication type\r\n");
    return Ok(());
  };

  match auth.verify(&cfg.hostname, &cred.0, &cred.1).await {
    Ok(Some(principal)) => {
      state.principal = Some(principal);
      out.extend_from_slice(b"235 2.7.0 Authentication successful\r\n");
    }
    Ok(None) => {
      out.extend_from_slice(b"535 5.7.8 Authentication credentials invalid\r\n");
    }
    Err(err) => {
      let reply = format_reply_line(
        454,
        &format!("4.7.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      out.extend_from_slice(&reply);
    }
  }
  Ok(())
}

/// Handles `MAIL FROM` for submission sessions.
#[cfg(feature = "send")]
pub(crate) fn handle_submit_mail<P>(
  cfg: &SmtpServerCfg,
  arg: &str,
  tls_active: bool,
  state: &mut SubmitState<P>,
  out: &mut Vec<u8>,
) {
  if !tls_active {
    out.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
    return;
  }
  if state.principal.is_none() {
    out.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
    return;
  }
  let Some(sender) = parse_envelope_addr(arg, "FROM", false) else {
    out.extend_from_slice(b"501 5.1.7 Bad sender address syntax\r\n");
    return;
  };
  if let Some(size) = extract_size_param(arg)
    && size > cfg.max_msg_byte
  {
    out.extend_from_slice(b"552 5.3.4 Message size exceeds fixed limit\r\n");
    return;
  }
  state.sender = Some(sender);
  state.rcpt_li.clear();
  out.extend_from_slice(b"250 2.1.0 OK\r\n");
}

/// Handles `RCPT TO` for submission sessions.
#[cfg(feature = "send")]
pub(crate) fn handle_submit_rcpt<P>(
  cfg: &SmtpServerCfg,
  arg: &str,
  tls_active: bool,
  state: &mut SubmitState<P>,
  out: &mut Vec<u8>,
) {
  if !tls_active {
    out.extend_from_slice(b"530 5.7.0 Must issue a STARTTLS command first\r\n");
    return;
  }
  if state.principal.is_none() {
    out.extend_from_slice(b"530 5.7.0 Authentication required\r\n");
    return;
  }
  if state.sender.is_none() {
    out.extend_from_slice(b"503 5.5.1 Need MAIL command\r\n");
    return;
  }
  if state.rcpt_li.len() >= cfg.max_rcpt_cnt {
    out.extend_from_slice(b"452 4.5.3 Too many recipients\r\n");
    return;
  }
  let Some(rcpt) = parse_envelope_addr(arg, "TO", false) else {
    out.extend_from_slice(b"501 5.1.3 Bad recipient address syntax\r\n");
    return;
  };
  state.rcpt_li.push(rcpt);
  out.extend_from_slice(b"250 2.1.5 OK\r\n");
}

/// Streams a dot-stuffed `DATA` payload directly into [`SmtpDeliverSpi`].
pub(crate) async fn stream_data<D: TcpDriver, Del: SmtpDeliverSpi>(
  conn: &mut BufferedConn<D>,
  deliver: &Del,
  tx: Del::Tx,
  max_msg_byte: usize,
) -> Result<()> {
  conn
    .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
    .await?;

  let mut unstuffer = DotUnstuffer::new();
  let mut chunk = Vec::with_capacity(8 * 1024);
  let mut total_byte = 0usize;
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
        fail_reply = Some(format_reply_line(
          451,
          &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
        ));
      }
    } else if total_byte > drain_limit {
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
      let reply = format_reply_line(
        451,
        &format!("4.3.0 {}", sanitize_reply_msg(&err.to_string())),
      );
      conn.write_all(&reply).await?;
    }
  }
  Ok(())
}
