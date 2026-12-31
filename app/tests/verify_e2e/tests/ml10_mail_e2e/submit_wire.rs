//! Verified STARTTLS SMTP client, capture sink, and live UDP DNS verifier adapter
//! shared by the ML10 submission and patrol E2E test.

use core::{result::Result as CoreResult, time::Duration};
use std::{
  io::{BufRead, BufReader, Write},
  net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener as StdTcpListener},
  path::PathBuf,
};

use anydb_srv::service::{AuthDnsErr, AuthDnsSpi, parse_reply_code};
use hio::{
  buf::{AsyncReadRent, LocalBufMut, WriteRentExt},
  cert::{
    SharedCfg,
    client::{client_config_builder, load_pem_root_store},
  },
  current_net_core, spawn_blocking,
  tcp::TcpStream,
  tls::{TlsConnector, TlsStream},
};

use super::wire;

pub(crate) fn run_smtp_sink_once(listener: StdTcpListener) -> Result<Vec<u8>, String> {
  listener.set_nonblocking(false).map_err(|e| e.to_string())?;
  let (stream, _) = listener.accept().map_err(|e| e.to_string())?;
  stream
    .set_read_timeout(Some(Duration::from_secs(30)))
    .map_err(|e| e.to_string())?;
  stream
    .set_write_timeout(Some(Duration::from_secs(30)))
    .map_err(|e| e.to_string())?;
  let mut writer = stream.try_clone().map_err(|e| e.to_string())?;
  let mut reader = BufReader::new(stream);
  writer
    .write_all(b"220 sink.ml10.test ESMTP ready\r\n")
    .map_err(|e| e.to_string())?;
  writer.flush().map_err(|e| e.to_string())?;

  let mut captured = Vec::new();
  let mut in_data = false;
  loop {
    let mut line = String::new();
    let n = reader.read_line(&mut line).map_err(|e| e.to_string())?;
    if n == 0 {
      return Err(String::from("smtp sink hit unexpected EOF"));
    }
    if in_data {
      if line == ".\r\n" || line == ".\n" {
        in_data = false;
        writer
          .write_all(b"250 2.0.0 Ok: queued\r\n")
          .map_err(|e| e.to_string())?;
        writer.flush().map_err(|e| e.to_string())?;
      } else if let Some(unstuffed) = line.strip_prefix("..") {
        captured.push(b'.');
        captured.extend_from_slice(unstuffed.as_bytes());
      } else {
        captured.extend_from_slice(line.as_bytes());
      }
      continue;
    }
    let upper = line.trim_end().to_ascii_uppercase();
    if upper.starts_with("EHLO") || upper.starts_with("HELO") {
      writer
        .write_all(b"250-sink.ml10.test\r\n250 8BITMIME\r\n")
        .map_err(|e| e.to_string())?;
    } else if upper.starts_with("MAIL FROM:") {
      writer
        .write_all(b"250 2.1.0 Ok\r\n")
        .map_err(|e| e.to_string())?;
    } else if upper.starts_with("RCPT TO:") {
      writer
        .write_all(b"250 2.1.5 Ok\r\n")
        .map_err(|e| e.to_string())?;
    } else if upper == "DATA" {
      in_data = true;
      writer
        .write_all(b"354 End data with <CR><LF>.<CR><LF>\r\n")
        .map_err(|e| e.to_string())?;
    } else if upper == "QUIT" {
      writer
        .write_all(b"221 2.0.0 Bye\r\n")
        .map_err(|e| e.to_string())?;
      writer.flush().map_err(|e| e.to_string())?;
      break;
    } else {
      writer
        .write_all(b"500 5.5.2 Command unrecognized\r\n")
        .map_err(|e| e.to_string())?;
    }
    writer.flush().map_err(|e| e.to_string())?;
  }
  Ok(captured)
}

enum SmtpClientIo {
  Plain(TcpStream),
  Tls(TlsStream<TcpStream>),
}

pub(crate) struct SmtpTlsClient {
  io: Option<SmtpClientIo>,
  buf: Vec<u8>,
  pos: usize,
}

impl SmtpTlsClient {
  pub(crate) async fn connect(addr: SocketAddr) -> Result<Self, String> {
    let tcp = TcpStream::connect(current_net_core(), addr)
      .await
      .map_err(|e| e.to_string())?;
    Ok(Self {
      io: Some(SmtpClientIo::Plain(tcp)),
      buf: Vec::new(),
      pos: 0,
    })
  }

  pub(crate) async fn upgrade_tls(
    &mut self,
    connector: &TlsConnector,
    sni: &str,
  ) -> Result<(), String> {
    let Some(SmtpClientIo::Plain(tcp)) = self.io.take() else {
      return Err(String::from("expected plaintext stream before STARTTLS"));
    };
    let tls = connector
      .connect(sni, tcp)
      .await
      .map_err(|e| e.to_string())?;
    self.buf.clear();
    self.pos = 0;
    self.io = Some(SmtpClientIo::Tls(tls));
    Ok(())
  }

  async fn write_raw(&mut self, data: &[u8]) -> Result<(), String> {
    let mut tx = LocalBufMut::with_cap(data.len());
    tx.put_slice(data);
    let frozen = tx.freeze();
    let res = match self.io.as_mut().ok_or("closed client io")? {
      SmtpClientIo::Plain(tcp) => tcp.write_all(frozen).await.0,
      SmtpClientIo::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res.map_err(|e| e.to_string())
  }

  async fn read_line(&mut self) -> Result<String, String> {
    loop {
      if let Some(rel) = self.buf[self.pos..].iter().position(|&b| b == b'\n') {
        let len = rel + 1;
        let line = String::from_utf8(self.buf[self.pos..self.pos + len].to_vec())
          .map_err(|e| e.to_string())?;
        self.pos += len;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return Ok(line);
      }
      let rx = LocalBufMut::with_cap(4096);
      let (res, out) = match self.io.as_mut().ok_or("closed client io")? {
        SmtpClientIo::Plain(tcp) => tcp.read(rx).await,
        SmtpClientIo::Tls(tls) => tls.read(rx).await,
      };
      let n = res.map_err(|e| e.to_string())?;
      if n == 0 {
        return Err(String::from("unexpected EOF waiting for SMTP reply"));
      }
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  pub(crate) async fn read_reply(&mut self) -> Result<(u16, String), String> {
    let mut body = String::new();
    loop {
      let line = self.read_line().await?;
      let (code, more, text) =
        parse_reply_code(&line).ok_or_else(|| format!("invalid reply line: {line}"))?;
      if !body.is_empty() {
        body.push('\n');
      }
      body.push_str(text);
      if !more {
        return Ok((code, body));
      }
    }
  }

  pub(crate) async fn cmd(&mut self, raw: &[u8]) -> Result<(u16, String), String> {
    self.write_raw(raw).await?;
    self.read_reply().await
  }
}

pub(crate) fn build_verified_connector() -> Result<TlsConnector, String> {
  let ca_path =
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../cli/tests/data/tls_ca_cert.pem");
  let roots = load_pem_root_store(&ca_path).map_err(|e| e.to_string())?;
  let cfg = client_config_builder()
    .map_err(|e| e.to_string())?
    .with_root_certificates(roots)
    .with_no_client_auth();
  Ok(TlsConnector::new(
    SharedCfg::new(cfg),
    current_net_core().shared_pool(),
  ))
}

pub(crate) struct LiveUdpDns {
  pub(crate) port: u16,
}

impl AuthDnsSpi for LiveUdpDns {
  async fn lookup_txt(&self, name: &str) -> CoreResult<Vec<String>, AuthDnsErr> {
    let port = self.port;
    let owner = name.to_owned();
    let res = spawn_blocking(move || wire::dns_txt_follow_cname(port, &owner))
      .await
      .map_err(|_| AuthDnsErr::TempError)?;
    match res {
      Ok(txt) if !txt.is_empty() => Ok(txt),
      Ok(_) => Err(AuthDnsErr::NotFound),
      Err(_) => Err(AuthDnsErr::TempError),
    }
  }

  async fn lookup_a(&self, _name: &str) -> CoreResult<Vec<Ipv4Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_aaaa(&self, _name: &str) -> CoreResult<Vec<Ipv6Addr>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }

  async fn lookup_mx(&self, _name: &str) -> CoreResult<Vec<String>, AuthDnsErr> {
    Err(AuthDnsErr::NotFound)
  }
}
