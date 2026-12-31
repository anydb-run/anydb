//! Shared blocking wire probes for the ML10 mail, cluster and admin UDS suites.

use core::fmt::Display;
use std::{
  io::{BufRead, BufReader, Read, Write},
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream, UdpSocket},
  os::unix::net::UnixStream,
  path::Path,
  time::Duration,
};

use anydb_admin_proto::{
  AdminUdsChallenge, AdminUdsRequest, AdminUdsResponse, UDS_FRAME_LEN_PREFIX_BYTE,
  decode_uds_frame_len, decode_uds_payload, encode_uds_frame,
};

/// Budget for dialing a freshly booted listener.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// Budget for one request and response round trip.
pub(crate) const IO_TIMEOUT: Duration = Duration::from_secs(20);

pub(crate) fn err_str(err: impl Display) -> String {
  err.to_string()
}

/// Reads one HTTP response from `addr` and returns the raw status line plus body.
pub(crate) fn http_get(addr: SocketAddr, path: &str) -> Result<String, String> {
  let mut sock = TcpStream::connect_timeout(&addr, Duration::from_millis(500)).map_err(err_str)?;
  sock
    .set_read_timeout(Some(Duration::from_secs(5)))
    .map_err(err_str)?;
  sock
    .set_write_timeout(Some(Duration::from_secs(5)))
    .map_err(err_str)?;
  let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
  sock.write_all(req.as_bytes()).map_err(err_str)?;
  let mut out = String::new();
  sock.read_to_string(&mut out).map_err(err_str)?;
  Ok(out)
}

fn read_uds_frame(stream: &mut UnixStream) -> Result<Vec<u8>, String> {
  let mut hdr = [0_u8; UDS_FRAME_LEN_PREFIX_BYTE];
  stream.read_exact(&mut hdr).map_err(err_str)?;
  let len = decode_uds_frame_len(hdr).map_err(err_str)?;
  let mut payload = vec![0_u8; len];
  stream.read_exact(&mut payload).map_err(err_str)?;
  Ok(payload)
}

/// Sends one `init` request over the local `0600` admin UDS and returns the response.
pub(crate) fn send_uds_init(
  sock: &Path,
  admin_user: &str,
  password: &str,
  engine_mask: u64,
) -> Result<AdminUdsResponse, String> {
  let mut stream = UnixStream::connect(sock)
    .map_err(|err| format!("connect admin uds {}: {err}", sock.display()))?;
  stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(err_str)?;
  stream
    .set_write_timeout(Some(IO_TIMEOUT))
    .map_err(err_str)?;
  let challenge_buf = read_uds_frame(&mut stream)?;
  let _challenge: AdminUdsChallenge = decode_uds_payload(&challenge_buf).map_err(err_str)?;
  let req = AdminUdsRequest::Init {
    admin_user: String::from(admin_user),
    password: String::from(password),
    engine_mask,
  };
  let frame = encode_uds_frame(&req).map_err(err_str)?;
  stream.write_all(&frame).map_err(err_str)?;
  stream.flush().map_err(err_str)?;
  let resp_buf = read_uds_frame(&mut stream)?;
  decode_uds_payload(&resp_buf).map_err(err_str)
}

/// Blocking SMTP client probe holding the greeting and reply reader.
pub(crate) struct SmtpProbe {
  pub(super) reader: BufReader<TcpStream>,
  pub(super) writer: TcpStream,
}

impl SmtpProbe {
  /// Dials the local SMTP port and consumes the `220` greeting.
  pub(crate) fn connect(port: u16) -> Result<Self, String> {
    let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
    let stream = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
      .map_err(|err| format!("dial smtp {addr}: {err}"))?;
    stream.set_read_timeout(Some(IO_TIMEOUT)).map_err(err_str)?;
    stream
      .set_write_timeout(Some(IO_TIMEOUT))
      .map_err(err_str)?;
    let writer = stream.try_clone().map_err(err_str)?;
    let mut probe = Self {
      reader: BufReader::new(stream),
      writer,
    };
    let greeting = probe.read_reply()?;
    if !greeting.starts_with("220") {
      return Err(format!("smtp {addr} greeting was `{greeting}`"));
    }
    Ok(probe)
  }

  fn read_reply(&mut self) -> Result<String, String> {
    let mut out = String::new();
    loop {
      let mut line = String::new();
      let n = self.reader.read_line(&mut line).map_err(err_str)?;
      if n == 0 {
        return Err(String::from("smtp connection closed mid reply"));
      }
      out.push_str(&line);
      if line.len() < 4 || line.as_bytes()[3] != b'-' {
        return Ok(out);
      }
    }
  }

  pub(super) fn cmd(&mut self, line: &str) -> Result<String, String> {
    self.writer.write_all(line.as_bytes()).map_err(err_str)?;
    self.writer.write_all(b"\r\n").map_err(err_str)?;
    self.writer.flush().map_err(err_str)?;
    self.read_reply()
  }

  /// Runs `EHLO` and returns the complete multi-line capability reply.
  pub(crate) fn ehlo(&mut self, domain: &str) -> Result<String, String> {
    let reply = self.cmd(&format!("EHLO {domain}"))?;
    if !reply.starts_with("250") {
      return Err(format!("smtp EHLO rejected: `{reply}`"));
    }
    Ok(reply)
  }

  /// Runs `QUIT` and requires the `221` closing reply.
  pub(crate) fn quit(mut self) -> Result<(), String> {
    let reply = self.cmd("QUIT")?;
    if !reply.starts_with("221") {
      return Err(format!("smtp QUIT rejected: `{reply}`"));
    }
    Ok(())
  }
}

/// Standard `A probe.example.` query with query id `0x4d31` and RD set.
const DNS_QUERY: [u8; 31] = *b"\x4d\x31\x01\0\0\x01\0\0\0\0\0\0\x05probe\x07example\0\0\x01\0\x01";

fn check_dns_reply(reply: &[u8]) -> Result<(), String> {
  if reply.len() < 12 {
    return Err(format!("reply is only {} bytes", reply.len()));
  }
  if reply[0] != DNS_QUERY[0] || reply[1] != DNS_QUERY[1] {
    return Err(String::from("reply echoed a different query id"));
  }
  if reply[2] & 0x80 == 0 {
    return Err(String::from("reply is missing the QR bit"));
  }
  Ok(())
}

/// Probes one authoritative DNS port over both UDP and TCP.
pub(crate) fn probe_dns_port(port: u16) -> Result<(), String> {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
  let sock = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).map_err(err_str)?;
  sock
    .set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(err_str)?;
  sock
    .send_to(&DNS_QUERY, addr)
    .map_err(|err| format!("dns udp send to {addr}: {err}"))?;
  let mut buf = [0_u8; 512];
  let (n, _) = sock
    .recv_from(&mut buf)
    .map_err(|err| format!("dns udp recv from {addr}: {err}"))?;
  check_dns_reply(&buf[..n]).map_err(|err| format!("dns udp reply: {err}"))?;

  let mut tcp = TcpStream::connect_timeout(&addr, CONNECT_TIMEOUT)
    .map_err(|err| format!("dns tcp connect to {addr}: {err}"))?;
  tcp
    .set_read_timeout(Some(Duration::from_secs(3)))
    .map_err(err_str)?;
  let len = u16::try_from(DNS_QUERY.len())
    .map_err(err_str)?
    .to_be_bytes();
  tcp.write_all(&len).map_err(err_str)?;
  tcp.write_all(&DNS_QUERY).map_err(err_str)?;
  tcp.flush().map_err(err_str)?;
  let mut len_buf = [0_u8; 2];
  tcp.read_exact(&mut len_buf).map_err(err_str)?;
  let reply_len = usize::from(u16::from_be_bytes(len_buf));
  let mut reply = vec![0_u8; reply_len];
  tcp.read_exact(&mut reply).map_err(err_str)?;
  check_dns_reply(&reply).map_err(|err| format!("dns tcp reply: {err}"))?;
  Ok(())
}
