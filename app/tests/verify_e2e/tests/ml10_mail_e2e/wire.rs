//! Blocking wire probes for the ML10 mail, DNS, SQL and admin UDS suite.

#[path = "wire_base.rs"]
mod base;
use std::{
  io::{Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
  str::from_utf8,
  thread,
  time::{Duration, Instant},
};

use anydb_pg_proto::{
  BeMessage, ClientExchange, ErrorResponse, FeMessage, FeStartupPacket, ProtocolVersion,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, StartupParamBuilder,
};

pub(crate) use self::base::*;

/// Polls `path` until the admin listener answers and returns the first response.
pub(crate) fn http_get_until(
  addr: SocketAddr,
  path: &str,
  budget: Duration,
) -> Result<String, String> {
  let deadline = Instant::now() + budget;
  let mut last;
  loop {
    match http_get(addr, path) {
      Ok(body) => return Ok(body),
      Err(err) => last = err,
    }
    if Instant::now() >= deadline {
      return Err(format!(
        "{addr}{path} did not answer within {budget:?}: {last}"
      ));
    }
    thread::sleep(Duration::from_millis(80));
  }
}

fn fe_frame(message: &FeMessage<'_>) -> Result<Vec<u8>, String> {
  let mut out = Vec::new();
  message.encode(&mut out).map_err(err_str)?;
  Ok(out)
}

fn error_text(err: &ErrorResponse<'_>) -> String {
  format!("{}: {}", err.sqlstate.as_str(), err.message)
}

fn read_pg_frame(stream: &mut TcpStream) -> Result<(u8, Vec<u8>), String> {
  let mut head = [0_u8; 5];
  stream.read_exact(&mut head).map_err(err_str)?;
  let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]);
  let body_len = len
    .checked_sub(4)
    .ok_or_else(|| format!("pg wire frame length {len} is shorter than its header"))?;
  let mut body = vec![0_u8; usize::try_from(body_len).map_err(err_str)?];
  stream.read_exact(&mut body).map_err(err_str)?;
  Ok((head[0], body))
}

/// One authenticated PostgreSQL v3 SCRAM-SHA-256 connection.
pub(crate) struct PgConn {
  stream: TcpStream,
  closed: bool,
}

impl PgConn {
  /// Dials `addr` and authenticates with SCRAM-SHA-256 up to the first `ReadyForQuery`.
  pub(crate) fn connect(
    addr: SocketAddr,
    user: &str,
    password: &str,
    database: &str,
  ) -> Result<Self, String> {
    let mut stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
      .map_err(|err| format!("dial {addr}: {err}"))?;
    stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(err_str)?;
    stream
      .set_write_timeout(Some(IO_TIMEOUT))
      .map_err(err_str)?;
    stream.set_nodelay(true).map_err(err_str)?;
    let mut builder = StartupParamBuilder::new();
    builder.insert("user", user).map_err(err_str)?;
    builder.insert("database", database).map_err(err_str)?;
    builder
      .insert("application_name", "ml10_mail_e2e")
      .map_err(err_str)?;
    let mut out = Vec::new();
    FeStartupPacket::StartupMessage {
      version: ProtocolVersion::new(3, 0),
      param: builder.as_param(),
    }
    .encode(&mut out)
    .map_err(err_str)?;
    stream.write_all(&out).map_err(err_str)?;

    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    loop {
      let (tag, body) = read_pg_frame(&mut stream)?;
      let mut outgoing: Option<Vec<u8>> = None;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::AuthenticationOk => authenticated = true,
        BeMessage::AuthenticationSasl { method_li } => {
          if !method_li.contains(&SCRAM_SHA_256) {
            return Err(String::from("server offered no SCRAM-SHA-256"));
          }
          let client = ClientExchange::new(user, password).map_err(err_str)?;
          let first = client.first();
          outgoing = Some(fe_frame(&FeMessage::SaslInitialResponse(
            SaslInitialResponse {
              mechanism: SCRAM_SHA_256,
              data: Some(first.as_bytes()),
            },
          ))?);
          exchange = Some(client);
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let challenge = from_utf8(data).map_err(err_str)?;
          let client = exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL continuation"))?;
          let final_message = client.final_message(challenge).map_err(err_str)?;
          outgoing = Some(fe_frame(&FeMessage::SaslResponse(SaslResponse {
            data: final_message.as_bytes(),
          }))?);
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          let verifier = from_utf8(data).map_err(err_str)?;
          exchange
            .as_mut()
            .ok_or_else(|| String::from("unexpected SASL completion"))?
            .verify_server_final(verifier)
            .map_err(err_str)?;
        }
        BeMessage::ErrorResponse(err) => return Err(error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
      if let Some(payload) = outgoing {
        stream.write_all(&payload).map_err(err_str)?;
        stream.flush().map_err(err_str)?;
      }
    }
    if !authenticated {
      return Err(String::from("authentication did not complete"));
    }
    Ok(Self {
      stream,
      closed: false,
    })
  }

  /// Runs one scalar simple query and returns the first cell of the first row.
  pub(crate) fn scalar(&mut self, sql: &str) -> Result<Option<String>, String> {
    let rows = self.query_rows(sql)?;
    Ok(
      rows
        .into_iter()
        .next()
        .and_then(|mut r| r.drain(..).next())
        .flatten(),
    )
  }

  /// Runs one simple SQL query and returns every row formatted as UTF-8 text cells.
  pub(crate) fn query_rows(&mut self, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
    let payload = fe_frame(&FeMessage::Query { query: sql })?;
    self.stream.write_all(&payload).map_err(err_str)?;
    self.stream.flush().map_err(err_str)?;
    let mut rows = Vec::new();
    let mut failure: Option<String> = None;
    loop {
      let (tag, body) = read_pg_frame(&mut self.stream)?;
      match BeMessage::parse_body(tag, &body).map_err(err_str)? {
        BeMessage::DataRow(field_li) => {
          let row = field_li
            .iter()
            .map(|cell| cell.map(|raw| String::from_utf8_lossy(raw).into_owned()))
            .collect();
          rows.push(row);
        }
        BeMessage::ErrorResponse(err) => failure = Some(error_text(&err)),
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
    }
    match failure {
      Some(err) => Err(err),
      None => Ok(rows),
    }
  }

  /// Executes a simple SQL statement expecting no error response.
  pub(crate) fn exec(&mut self, sql: &str) -> Result<(), String> {
    let _ = self.query_rows(sql)?;
    Ok(())
  }

  /// Sends `Terminate` and closes the connection.
  pub(crate) fn close(mut self) -> Result<(), String> {
    self.send_terminate()
  }

  fn send_terminate(&mut self) -> Result<(), String> {
    if self.closed {
      return Ok(());
    }
    self.closed = true;
    let payload = fe_frame(&FeMessage::Terminate)?;
    self.stream.write_all(&payload).map_err(err_str)?;
    self.stream.flush().map_err(err_str)
  }
}

impl Drop for PgConn {
  fn drop(&mut self) {
    let _ = self.send_terminate();
  }
}

impl SmtpProbe {
  /// Upgrades the session with `STARTTLS` and validates the TLS 1.2 `ServerHello`.
  pub(crate) fn starttls(mut self, sni: &str) -> Result<(), String> {
    let reply = self.cmd("STARTTLS")?;
    if !reply.starts_with("220") {
      return Err(format!("smtp STARTTLS rejected: `{reply}`"));
    }
    let hello = build_tls12_client_hello(sni)?;
    self.writer.write_all(&hello).map_err(err_str)?;
    self.writer.flush().map_err(err_str)?;
    let mut hdr = [0_u8; 5];
    self.reader.read_exact(&mut hdr).map_err(err_str)?;
    if hdr[0] != 0x16 {
      return Err(format!(
        "expected TLS handshake record, got 0x{:02x}",
        hdr[0]
      ));
    }
    if hdr[1] != 0x03 {
      return Err(format!("unexpected TLS record version 0x{:02x}", hdr[1]));
    }
    let payload_len = usize::from(u16::from_be_bytes([hdr[3], hdr[4]]));
    if payload_len < 4 {
      return Err(format!(
        "TLS handshake record payload too short: {payload_len}"
      ));
    }
    let mut payload = vec![0_u8; payload_len];
    self.reader.read_exact(&mut payload).map_err(err_str)?;
    if payload[0] != 0x02 {
      return Err(format!(
        "expected TLS ServerHello, got handshake type 0x{:02x}",
        payload[0]
      ));
    }
    Ok(())
  }
}

/// Builds an RFC 5246 TLS 1.2 `ClientHello` record carrying SNI `sni`.
fn build_tls12_client_hello(sni: &str) -> Result<Vec<u8>, String> {
  let mut extensions = Vec::new();
  let sni_len = u16::try_from(sni.len()).map_err(err_str)?;
  let name_list_len = sni_len
    .checked_add(3)
    .ok_or_else(|| String::from("sni name list length overflow"))?;
  let sni_ext_len = name_list_len
    .checked_add(2)
    .ok_or_else(|| String::from("sni extension length overflow"))?;
  // server_name (SNI): one host_name entry for `sni`.
  extensions.extend_from_slice(&[0x00, 0x00]);
  extensions.extend_from_slice(&sni_ext_len.to_be_bytes());
  extensions.extend_from_slice(&name_list_len.to_be_bytes());
  extensions.push(0x00);
  extensions.extend_from_slice(&sni_len.to_be_bytes());
  extensions.extend_from_slice(sni.as_bytes());
  // supported_groups: x25519, secp256r1.
  extensions.extend_from_slice(&[0x00, 0x0A, 0x00, 0x06, 0x00, 0x04, 0x00, 0x1D, 0x00, 0x17]);
  // ec_point_formats: uncompressed only.
  extensions.extend_from_slice(&[0x00, 0x0B, 0x00, 0x02, 0x01, 0x00]);
  // signature_algorithms: ecdsa_secp256r1_sha256, ecdsa_secp384r1_sha384.
  extensions.extend_from_slice(&[0x00, 0x0D, 0x00, 0x06, 0x00, 0x04, 0x04, 0x03, 0x05, 0x03]);
  // extended_master_secret with an empty body.
  extensions.extend_from_slice(&[0x00, 0x17, 0x00, 0x00]);
  // renegotiation_info carrying an empty renegotiated_connection.
  extensions.extend_from_slice(&[0xFF, 0x01, 0x00, 0x01, 0x00]);
  // supported_versions offering TLS 1.2 only.
  extensions.extend_from_slice(&[0x00, 0x2B, 0x00, 0x03, 0x02, 0x03, 0x03]);

  let mut body = Vec::new();
  body.extend_from_slice(&[0x03, 0x03]);
  for byte in 0..32_u8 {
    body.push(byte);
  }
  body.push(0x00);
  body.extend_from_slice(&[0x00, 0x06, 0xC0, 0x2B, 0xC0, 0x2C, 0xCC, 0xA9]);
  body.extend_from_slice(&[0x01, 0x00]);
  let ext_len = u16::try_from(extensions.len()).map_err(err_str)?;
  body.extend_from_slice(&ext_len.to_be_bytes());
  body.extend_from_slice(&extensions);

  let hs_len = u32::try_from(body.len()).map_err(err_str)?;
  if hs_len > 0x00FF_FFFF {
    return Err(format!("client hello body is too long: {hs_len}"));
  }
  let mut handshake = Vec::new();
  handshake.push(0x01);
  handshake.extend_from_slice(&hs_len.to_be_bytes()[1..]);
  handshake.extend_from_slice(&body);

  let rec_len = u16::try_from(handshake.len()).map_err(err_str)?;
  let mut record = Vec::new();
  record.extend_from_slice(&[0x16, 0x03, 0x01]);
  record.extend_from_slice(&rec_len.to_be_bytes());
  record.extend_from_slice(&handshake);
  Ok(record)
}

/// Decodes a PostgreSQL `\x...` hex-formatted `bytea` text cell.
pub(crate) fn decode_pg_bytea(raw: &str) -> Result<Vec<u8>, String> {
  let hex = raw
    .strip_prefix("\\x")
    .ok_or_else(|| format!("expected \\x bytea prefix, got `{raw}`"))?;
  let (pairs, rem) = hex.as_bytes().as_chunks::<2>();
  if !rem.is_empty() {
    return Err(String::from("odd hex length in bytea"));
  }
  let mut out = Vec::with_capacity(pairs.len());
  for chunk in pairs {
    let s = from_utf8(chunk).map_err(err_str)?;
    out.push(u8::from_str_radix(s, 16).map_err(err_str)?);
  }
  Ok(out)
}

/// Encodes raw bytes into lowercase hex without prefix.
pub(crate) fn encode_pg_hex(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(raw.len() * 2);
  for &byte in raw {
    out.push(char::from(HEX[usize::from(byte >> 4)]));
    out.push(char::from(HEX[usize::from(byte & 0x0F)]));
  }
  out
}

/// Standard RFC 4648 base64 encoder for `AUTH PLAIN`.
pub(crate) fn base64_encode(input: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
  for chunk in input.chunks(3) {
    let b0 = u32::from(chunk[0]);
    let b1 = u32::from(chunk.get(1).copied().unwrap_or(0));
    let b2 = u32::from(chunk.get(2).copied().unwrap_or(0));
    let triple = (b0 << 16) | (b1 << 8) | b2;
    out.push(char::from(
      TABLE[usize::try_from((triple >> 18) & 0x3F).unwrap_or(0)],
    ));
    out.push(char::from(
      TABLE[usize::try_from((triple >> 12) & 0x3F).unwrap_or(0)],
    ));
    out.push(if chunk.len() > 1 {
      char::from(TABLE[usize::try_from((triple >> 6) & 0x3F).unwrap_or(0)])
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      char::from(TABLE[usize::try_from(triple & 0x3F).unwrap_or(0)])
    } else {
      '='
    });
  }
  out
}

/// Encodes one TXT string into RFC 1035 length-prefixed character strings.
pub(crate) fn txt_rdata_wire(text: &str) -> Result<Vec<u8>, String> {
  let bytes = text.as_bytes();
  if bytes.is_empty() {
    return Ok(vec![0]);
  }
  let mut out = Vec::with_capacity(bytes.len() + bytes.len().div_ceil(255));
  for chunk in bytes.chunks(255) {
    let len = u8::try_from(chunk.len()).map_err(err_str)?;
    out.push(len);
    out.extend_from_slice(chunk);
  }
  Ok(out)
}

fn build_dns_wire_query(id: u16, owner: &str, qtype: u16) -> Result<Vec<u8>, String> {
  let mut pkt = Vec::with_capacity(64);
  pkt.extend_from_slice(&id.to_be_bytes());
  pkt.extend_from_slice(&[0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00]);
  for label in owner.trim_end_matches('.').split('.') {
    if label.is_empty() {
      continue;
    }
    let len = u8::try_from(label.len()).map_err(err_str)?;
    pkt.push(len);
    pkt.extend_from_slice(label.as_bytes());
  }
  pkt.push(0);
  pkt.extend_from_slice(&qtype.to_be_bytes());
  pkt.extend_from_slice(&1_u16.to_be_bytes());
  Ok(pkt)
}

fn decode_dns_name(pkt: &[u8], start: usize) -> Result<(String, usize), String> {
  let mut labels = Vec::new();
  let mut pos = start;
  let mut end_pos = None;
  let mut hops = 0_u8;
  loop {
    let len = *pkt
      .get(pos)
      .ok_or_else(|| String::from("truncated dns name"))?;
    if len == 0 {
      if end_pos.is_none() {
        end_pos = Some(pos + 1);
      }
      break;
    }
    if (len & 0xC0) == 0xC0 {
      let lo = *pkt
        .get(pos + 1)
        .ok_or_else(|| String::from("truncated dns pointer"))?;
      let ptr = usize::from(u16::from_be_bytes([len & 0x3F, lo]));
      if end_pos.is_none() {
        end_pos = Some(pos + 2);
      }
      hops = hops.saturating_add(1);
      if hops > 16 {
        return Err(String::from("dns pointer loop"));
      }
      pos = ptr;
      continue;
    }
    let label_end = pos + 1 + usize::from(len);
    let label = pkt
      .get(pos + 1..label_end)
      .ok_or_else(|| String::from("truncated dns label"))?;
    labels.push(String::from_utf8_lossy(label).into_owned());
    pos = label_end;
  }
  Ok((labels.join("."), end_pos.unwrap_or(pos + 1)))
}

/// Parsed TXT and CNAME answers from one UDP DNS reply.
pub(crate) struct DnsAnswers {
  pub(crate) rcode: u8,
  pub(crate) txt_li: Vec<String>,
  pub(crate) cname_li: Vec<String>,
}

/// Queries `127.0.0.1:port` for `(owner, qtype)` over UDP and decodes TXT/CNAME answers.
pub(crate) fn dns_query_udp(port: u16, owner: &str, qtype: u16) -> Result<DnsAnswers, String> {
  const QID: u16 = 0x4d32;
  let req = build_dns_wire_query(QID, owner, qtype)?;
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).map_err(err_str)?;
  sock
    .set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(err_str)?;
  sock.send_to(&req, addr).map_err(err_str)?;
  let mut buf = [0_u8; 4096];
  let (n, _) = sock.recv_from(&mut buf).map_err(err_str)?;
  let pkt = &buf[..n];
  if pkt.len() < 12 || pkt[0..2] != QID.to_be_bytes() || (pkt[2] & 0x80) == 0 {
    return Err(String::from("invalid dns header in reply"));
  }
  let rcode = pkt[3] & 0x0F;
  let qdcount = u16::from_be_bytes([pkt[4], pkt[5]]);
  let ancount = u16::from_be_bytes([pkt[6], pkt[7]]);
  let mut pos = 12_usize;
  for _ in 0..qdcount {
    let (_, next) = decode_dns_name(pkt, pos)?;
    pos = next + 4;
    if pos > pkt.len() {
      return Err(String::from("truncated dns question"));
    }
  }
  let mut txt_li = Vec::new();
  let mut cname_li = Vec::new();
  for _ in 0..ancount {
    let (_, next) = decode_dns_name(pkt, pos)?;
    let hdr = pkt
      .get(next..next + 10)
      .ok_or_else(|| String::from("truncated dns rr header"))?;
    let rtype = u16::from_be_bytes([hdr[0], hdr[1]]);
    let rdlen = usize::from(u16::from_be_bytes([hdr[8], hdr[9]]));
    let rdata_start = next + 10;
    let rdata_end = rdata_start + rdlen;
    let rdata = pkt
      .get(rdata_start..rdata_end)
      .ok_or_else(|| String::from("truncated dns rdata"))?;
    if rtype == 5 {
      let (target, _) = decode_dns_name(pkt, rdata_start)?;
      cname_li.push(target);
    } else if rtype == 16 {
      let mut off = 0_usize;
      let mut combined = String::new();
      while off < rdata.len() {
        let seg_len = usize::from(rdata[off]);
        let seg_end = off + 1 + seg_len;
        let seg = rdata
          .get(off + 1..seg_end)
          .ok_or_else(|| String::from("truncated txt segment"))?;
        combined.push_str(from_utf8(seg).map_err(err_str)?);
        off = seg_end;
      }
      txt_li.push(combined);
    }
    pos = rdata_end;
  }
  Ok(DnsAnswers {
    rcode,
    txt_li,
    cname_li,
  })
}

/// Queries TXT records at `owner` and chases explicit CNAME hops when present.
pub(crate) fn dns_txt_follow_cname(port: u16, owner: &str) -> Result<Vec<String>, String> {
  let mut cur = owner.trim_end_matches('.').to_owned();
  for _ in 0..4 {
    let ans = dns_query_udp(port, &cur, 16)?;
    if ans.rcode != 0 {
      return Ok(Vec::new());
    }
    if !ans.txt_li.is_empty() {
      return Ok(ans.txt_li);
    }
    if let Some(target) = ans.cname_li.first() {
      cur = target.clone();
      continue;
    }
    let cname_ans = dns_query_udp(port, &cur, 5)?;
    if cname_ans.rcode != 0 {
      return Ok(Vec::new());
    }
    let Some(target) = cname_ans.cname_li.first() else {
      return Ok(Vec::new());
    };
    cur = target.clone();
  }
  Ok(Vec::new())
}
