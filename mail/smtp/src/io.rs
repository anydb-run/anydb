//! Buffered plaintext/TLS stream wrapper supporting in-place `STARTTLS` upgrade.

use core::time::Duration;
use std::rc::Rc;

use hio_buf::{BufPool, LocalBufMut, WriteRentExt};
use hio_cert::{CertStore, Clock, SharedCfg};
use hio_cert_trait::CertLoader;
use hio_exec::timeout;
use hio_tcp::TcpStream;
#[cfg(feature = "send")]
use hio_tls::TlsConnector;
use hio_tls::{TlsAcceptor, TlsStream};
use hio_trait::{AsyncReadRent, TcpDriver};
#[cfg(feature = "send")]
use rustls::ClientConfig;
use rustls::ServerConfig;

#[cfg(feature = "send")]
use crate::proto::{MAX_REPLY_LINE_BYTE, parse_reply_code};
use crate::{
  error::{Result, SmtpError},
  proto::MAX_CMD_LINE_BYTE,
};

/// Read chunk size used while filling the connection buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;

/// Active transport variant for one SMTP connection.
pub(crate) enum SmtpStream<D: TcpDriver> {
  /// Plaintext TCP transport.
  Plain(TcpStream<D>),
  /// TLS-encrypted transport after implicit TLS or `STARTTLS`.
  Tls(TlsStream<TcpStream<D>>),
}

impl<D: TcpDriver> SmtpStream<D> {
  /// Returns whether TLS encryption is active.
  #[inline]
  pub(crate) const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_))
  }

  /// Reads up to `READ_CHUNK_BYTE` bytes into `dst`.
  async fn read_once(&mut self) -> Result<Vec<u8>> {
    let buf = LocalBufMut::with_cap(READ_CHUNK_BYTE);
    let (res, out) = match self {
      Self::Plain(tcp) => tcp.read(buf).await,
      Self::Tls(tls) => tls.read(buf).await,
    };
    let n = res?;
    Ok(out.as_slice()[..n].to_vec())
  }

  /// Writes all bytes of `data` to the transport.
  async fn write_all_raw(&mut self, data: &[u8]) -> Result<()> {
    if data.is_empty() {
      return Ok(());
    }
    let mut buf = LocalBufMut::with_cap(data.len());
    buf.put_slice(data);
    let frozen = buf.freeze();
    let res = match self {
      Self::Plain(tcp) => tcp.write_all(frozen).await.0,
      Self::Tls(tls) => tls.write_all(frozen).await.0,
    };
    res?;
    Ok(())
  }
}

/// Buffered SMTP connection retaining leftover bytes for pipelining and `DATA` streaming.
pub(crate) struct BufferedConn<D: TcpDriver> {
  io: Option<SmtpStream<D>>,
  rx: Vec<u8>,
  pos: usize,
  io_timeout: Duration,
}

impl<D: TcpDriver> BufferedConn<D> {
  /// Wraps a plaintext TCP stream.
  pub(crate) fn plain(tcp: TcpStream<D>, io_timeout: Duration) -> Self {
    Self {
      io: Some(SmtpStream::Plain(tcp)),
      rx: Vec::with_capacity(READ_CHUNK_BYTE),
      pos: 0,
      io_timeout,
    }
  }

  /// Returns whether TLS is currently active.
  #[inline]
  pub(crate) fn is_tls(&self) -> bool {
    self.io.as_ref().is_some_and(SmtpStream::is_tls)
  }

  /// Returns whether the buffer already holds a complete `\n`-terminated line.
  #[inline]
  pub(crate) fn has_buffered_line(&self) -> bool {
    self.rx[self.pos..].contains(&b'\n')
  }

  /// Returns whether any unread plaintext/ciphertext bytes remain buffered.
  #[inline]
  pub(crate) fn has_buffered_byte(&self) -> bool {
    self.pos < self.rx.len()
  }

  /// Compacts consumed bytes when the buffer cursor advances.
  fn compact(&mut self) {
    if self.pos == 0 {
      return;
    }
    if self.pos >= self.rx.len() {
      self.rx.clear();
      self.pos = 0;
    } else if self.pos >= READ_CHUNK_BYTE {
      self.rx.drain(..self.pos);
      self.pos = 0;
    }
  }

  /// Reads more bytes from the underlying transport into `self.rx`.
  pub(crate) async fn fill(&mut self) -> Result<usize> {
    self.compact();
    let Some(io) = self.io.as_mut() else {
      return Err(SmtpError::Closed);
    };
    let chunk = match timeout(self.io_timeout, io.read_once()).await {
      Ok(Ok(data)) => data,
      Ok(Err(err)) => return Err(err),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    let n = chunk.len();
    self.rx.extend_from_slice(&chunk);
    Ok(n)
  }

  /// Returns unread buffered bytes.
  #[inline]
  pub(crate) fn pending(&self) -> &[u8] {
    &self.rx[self.pos..]
  }

  /// Advances the read cursor past `consumed` bytes.
  #[inline]
  pub(crate) fn consume(&mut self, consumed: usize) {
    self.pos = (self.pos + consumed).min(self.rx.len());
    if self.pos == self.rx.len() {
      self.rx.clear();
      self.pos = 0;
    }
  }

  /// Reads one `\n`-terminated UTF-8 line up to `max_len` bytes.
  ///
  /// Returns `Ok(None)` on clean EOF with no buffered partial line.
  pub(crate) async fn read_line_limit(&mut self, max_len: usize) -> Result<Option<String>> {
    loop {
      let pending = &self.rx[self.pos..];
      if let Some(rel) = pending.iter().position(|&b| b == b'\n') {
        let line_len = rel + 1;
        if line_len > max_len {
          return Err(SmtpError::Protocol("command line too long".to_owned()));
        }
        let line_byte = self.rx[self.pos..self.pos + line_len].to_vec();
        self.consume(line_len);
        let line = String::from_utf8(line_byte)
          .map_err(|_| SmtpError::Protocol("non-UTF-8 line".to_owned()))?;
        return Ok(Some(line));
      }
      if pending.len() > max_len {
        return Err(SmtpError::Protocol("line exceeds length limit".to_owned()));
      }
      if self.fill().await? == 0 {
        if self.pos < self.rx.len() {
          return Err(SmtpError::Closed);
        }
        return Ok(None);
      }
    }
  }

  /// Reads one SMTP command line bounded by [`MAX_CMD_LINE_BYTE`].
  pub(crate) async fn read_cmd_line(&mut self) -> Result<Option<String>> {
    self.read_line_limit(MAX_CMD_LINE_BYTE).await
  }

  /// Reads a single or multi-line SMTP server reply into `(code, combined_text)`.
  #[cfg(feature = "send")]
  pub(crate) async fn read_reply(&mut self) -> Result<(u16, String)> {
    let mut text = String::new();
    let mut first_code = None;
    loop {
      let Some(line) = self.read_line_limit(MAX_REPLY_LINE_BYTE).await? else {
        return Err(SmtpError::Closed);
      };
      let Some((code, has_more, msg)) = parse_reply_code(&line) else {
        return Err(SmtpError::Protocol(format!(
          "malformed reply line: {}",
          line.trim_end()
        )));
      };
      if let Some(prev) = first_code {
        if prev != code {
          return Err(SmtpError::Protocol(format!(
            "inconsistent multi-line reply code: {prev} vs {code}"
          )));
        }
      } else {
        first_code = Some(code);
      }
      if !text.is_empty() {
        text.push('\n');
      }
      text.push_str(msg);
      if !has_more {
        return Ok((code, text));
      }
    }
  }

  /// Writes all bytes in `data` within `self.io_timeout`.
  pub(crate) async fn write_all(&mut self, data: &[u8]) -> Result<()> {
    let Some(io) = self.io.as_mut() else {
      return Err(SmtpError::Closed);
    };
    match timeout(self.io_timeout, io.write_all_raw(data)).await {
      Ok(res) => res,
      Err(_elapsed) => Err(SmtpError::Timeout),
    }
  }

  /// Upgrades a plaintext server connection to TLS using a fixed config.
  pub(crate) async fn upgrade_server_fixed(
    &mut self,
    cfg: &SharedCfg<ServerConfig>,
    pool: &Rc<BufPool>,
  ) -> Result<()> {
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let acceptor = TlsAcceptor::new(SharedCfg::clone(cfg), Rc::clone(pool));
    let tls = match timeout(self.io_timeout, acceptor.accept(tcp)).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx.clear();
    self.pos = 0;
    self.io = Some(SmtpStream::Tls(tls));
    Ok(())
  }

  /// Upgrades a plaintext server connection to TLS with dynamic SNI selection.
  pub(crate) async fn upgrade_server_store<L: CertLoader, C: Clock>(
    &mut self,
    store: &CertStore<L, C>,
    pool: &Rc<BufPool>,
  ) -> Result<()> {
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let handshake =
      TlsAcceptor::accept_with_resolver(pool, tcp, async |sni| store.resolve_tcp(sni).await);
    let tls = match timeout(self.io_timeout, handshake).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx.clear();
    self.pos = 0;
    self.io = Some(SmtpStream::Tls(tls));
    Ok(())
  }

  /// Upgrades a plaintext client connection to TLS verifying `server_name`.
  #[cfg(feature = "send")]
  pub(crate) async fn upgrade_client_tls(
    &mut self,
    server_name: &str,
    cfg: &SharedCfg<ClientConfig>,
    pool: &Rc<BufPool>,
  ) -> Result<()> {
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let connector = TlsConnector::new(SharedCfg::clone(cfg), Rc::clone(pool));
    let tls = match timeout(self.io_timeout, connector.connect(server_name, tcp)).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx.clear();
    self.pos = 0;
    self.io = Some(SmtpStream::Tls(tls));
    Ok(())
  }
}
