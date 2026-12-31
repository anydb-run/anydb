//! Buffered plaintext/TLS stream wrapper supporting in-place `STARTTLS` upgrade.

#[cfg(any(feature = "recv", feature = "send"))]
use core::future::Future;
use core::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  str,
  time::Duration,
};
use std::rc::Rc;

use hio_buf::{BufPool, PooledBuf, SizeClass, Slice, WriteRentExt};
use hio_cert::{CertStore, Clock, SharedCfg};
use hio_cert_trait::CertLoader;
use hio_exec::timeout;
#[cfg(any(feature = "recv", feature = "send"))]
use hio_exec::{Either, select, try_spawn_local};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_net::{AcceptBackoff, retry_accept_with};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_sync::{AbortToken, Gate};
#[cfg(any(feature = "recv", feature = "send"))]
use hio_tcp::TcpListener;
use hio_tcp::TcpStream;
#[cfg(feature = "send")]
use hio_tls::TlsConnector;
use hio_tls::{TlsAcceptor, TlsStream};
use hio_trait::{AsKtlsFd, AsyncReadRent, BufResult, IoResult, TcpDriver};
use ihash::HashMap;
#[cfg(feature = "send")]
use rustls::ClientConfig;
use rustls::ServerConfig;

#[cfg(feature = "send")]
use crate::proto::{MAX_REPLY_LINE_BYTE, parse_reply_code};
use crate::{
  error::{Result, SmtpError},
  proto::MAX_CMD_LINE_BYTE,
};

/// Per-core active connection counter enforcing total and per-IP concurrency caps.
#[derive(Default)]
pub(crate) struct ConnLimiter {
  total: usize,
  per_ip: HashMap<IpAddr, usize>,
}

impl ConnLimiter {
  pub(crate) fn try_acquire(
    limiter: &Rc<RefCell<Self>>,
    peer_ip: IpAddr,
    max_conn: usize,
    max_per_ip: usize,
  ) -> Option<ConnGuard> {
    let mut state = limiter.borrow_mut();
    if state.total >= max_conn {
      return None;
    }
    let ip_cnt = state.per_ip.get(&peer_ip).copied().unwrap_or(0);
    if ip_cnt >= max_per_ip {
      return None;
    }
    state.total += 1;
    state.per_ip.insert(peer_ip, ip_cnt + 1);
    Some(ConnGuard {
      limiter: Rc::clone(limiter),
      ip: peer_ip,
    })
  }
}

pub(crate) struct ConnGuard {
  limiter: Rc<RefCell<ConnLimiter>>,
  ip: IpAddr,
}

impl Drop for ConnGuard {
  fn drop(&mut self) {
    let mut state = self.limiter.borrow_mut();
    state.total = state.total.saturating_sub(1);
    if let Some(cnt) = state.per_ip.get_mut(&self.ip) {
      if *cnt <= 1 {
        state.per_ip.remove(&self.ip);
      } else {
        *cnt -= 1;
      }
    }
  }
}

/// Pooled block size used while reading SMTP commands and message payloads.
const READ_CLASS: SizeClass = SizeClass::K16;
/// Maximum number of lines permitted in a single multi-line SMTP reply.
#[cfg(feature = "send")]
const MAX_REPLY_LINES: usize = 64;
/// Maximum total accumulated text bytes in a single multi-line SMTP reply.
#[cfg(feature = "send")]
const MAX_REPLY_TOTAL_BYTE: usize = 64 * 1024;

/// Active transport variant for one SMTP connection.
pub(crate) enum SmtpStream<D: TcpDriver>
where
  D::Sock: AsKtlsFd,
{
  /// Plaintext TCP transport.
  Plain(TcpStream<D>),
  /// TLS-encrypted transport after implicit TLS or `STARTTLS`.
  Tls(TlsStream<TcpStream<D>>),
}

impl<D: TcpDriver> SmtpStream<D>
where
  D::Sock: AsKtlsFd,
{
  /// Returns whether TLS encryption is active.
  #[inline]
  pub(crate) const fn is_tls(&self) -> bool {
    matches!(self, Self::Tls(_))
  }

  /// Waits until the underlying stream is readable before renting a pooled block.
  async fn readable(&self) -> IoResult<()> {
    match self {
      Self::Plain(tcp) => tcp.readable().await,
      Self::Tls(tls) => tls.readable().await,
    }
  }

  /// Reads bytes directly into the writable tail of `slice`.
  async fn read_slice(&mut self, slice: Slice<PooledBuf>) -> BufResult<usize, Slice<PooledBuf>> {
    match self {
      Self::Plain(tcp) => tcp.read(slice).await,
      Self::Tls(tls) => tls.read(slice).await,
    }
  }

  /// Writes all bytes of `data` using pooled buffers.
  async fn write_all_pooled(&mut self, pool: &BufPool, data: &[u8]) -> Result<()> {
    if data.is_empty() {
      return Ok(());
    }
    let chunk_cap = SizeClass::K64.block_size();
    for chunk in data.chunks(chunk_cap) {
      let mut buf = pool
        .alloc_for(chunk.len())
        .unwrap_or_else(|| pool.alloc(SizeClass::K64));
      buf.open_mut(0, chunk.len()).copy_from_slice(chunk);
      let frozen = buf.freeze();
      let res = match self {
        Self::Plain(tcp) => tcp.write_all(frozen).await.0,
        Self::Tls(tls) => tls.write_all(frozen).await.0,
      };
      res?;
    }
    Ok(())
  }
}

/// Buffered SMTP connection borrowing `BufPool` blocks on demand and returning
/// them immediately once drained.
pub(crate) struct BufferedConn<D: TcpDriver>
where
  D::Sock: AsKtlsFd,
{
  io: Option<SmtpStream<D>>,
  pool: Rc<BufPool>,
  rx: Option<PooledBuf>,
  pos: usize,
  io_timeout: Duration,
  session_deadline_ns: Option<u64>,
  session_byte: usize,
  session_max_byte: usize,
}

impl<D: TcpDriver> BufferedConn<D>
where
  D::Sock: AsKtlsFd,
{
  /// Wraps a plaintext TCP stream without holding any resident read buffer.
  pub(crate) fn plain(tcp: TcpStream<D>, pool: Rc<BufPool>, io_timeout: Duration) -> Self {
    Self {
      io: Some(SmtpStream::Plain(tcp)),
      pool,
      rx: None,
      pos: 0,
      io_timeout,
      session_deadline_ns: None,
      session_byte: 0,
      session_max_byte: usize::MAX,
    }
  }

  /// Wraps a plaintext TCP stream enforcing session lifetime and total wire byte quotas.
  pub(crate) fn with_limits(
    tcp: TcpStream<D>,
    pool: Rc<BufPool>,
    io_timeout: Duration,
    session_timeout: Duration,
    session_max_byte: usize,
  ) -> Result<Self> {
    let session_deadline_ns = if session_timeout.is_zero() {
      None
    } else {
      let dur_ns = u64::try_from(session_timeout.as_nanos()).unwrap_or(u64::MAX);
      let now = hio_exec::try_now_ns()?;
      Some(now.saturating_add(dur_ns))
    };
    Ok(Self {
      io: Some(SmtpStream::Plain(tcp)),
      pool,
      rx: None,
      pos: 0,
      io_timeout,
      session_deadline_ns,
      session_byte: 0,
      session_max_byte: if session_max_byte == 0 {
        usize::MAX
      } else {
        session_max_byte
      },
    })
  }

  /// Updates the per-step I/O timeout for the upcoming protocol stage.
  #[cfg(feature = "send")]
  #[inline]
  pub(crate) fn set_io_timeout(&mut self, timeout: Duration) {
    self.io_timeout = timeout;
  }

  /// Returns the effective per-step timeout capped by the remaining session lifetime.
  fn step_timeout(&self) -> Result<Duration> {
    let Some(deadline_ns) = self.session_deadline_ns else {
      return Ok(self.io_timeout);
    };
    let now = hio_exec::try_now_ns()?;
    if now >= deadline_ns {
      return Err(SmtpError::Timeout);
    }
    let rem_ns = deadline_ns.saturating_sub(now);
    Ok(self.io_timeout.min(Duration::from_nanos(rem_ns)))
  }

  /// Returns whether TLS is currently active.
  #[inline]
  pub(crate) fn is_tls(&self) -> bool {
    self.io.as_ref().is_some_and(SmtpStream::is_tls)
  }

  /// Returns whether the buffer already holds a complete `\n`-terminated line.
  #[inline]
  pub(crate) fn has_buffered_line(&self) -> bool {
    self.pending().contains(&b'\n')
  }

  /// Returns whether any unread plaintext/ciphertext bytes remain buffered.
  #[inline]
  pub(crate) fn has_buffered_byte(&self) -> bool {
    self.rx.as_ref().is_some_and(|buf| self.pos < buf.len())
  }

  /// Moves unread bytes to offset `0` or returns an empty block to `pool`.
  fn compact(&mut self) {
    let Some(buf) = self.rx.as_mut() else {
      return;
    };
    if self.pos == 0 {
      return;
    }
    let len = buf.len();
    if self.pos >= len {
      self.rx = None;
      self.pos = 0;
      return;
    }
    let unread = len - self.pos;
    buf.copy_within(self.pos..len, 0);
    buf.truncate(unread);
    self.pos = 0;
  }

  /// Reads more bytes from the underlying transport straight into a pooled block.
  pub(crate) async fn fill(&mut self) -> Result<usize> {
    self.compact();
    let step_timeout = self.step_timeout()?;
    if self.rx.is_none() {
      let Some(io) = self.io.as_ref() else {
        return Err(SmtpError::Closed);
      };
      match timeout(step_timeout, io.readable()).await {
        Ok(Ok(())) => {}
        Ok(Err(err)) => return Err(err.into()),
        Err(_elapsed) => return Err(SmtpError::Timeout),
      }
    }
    let step_timeout = self.step_timeout()?;
    let buf = self
      .rx
      .take()
      .unwrap_or_else(|| self.pool.alloc(READ_CLASS));
    let start = buf.len();
    let cap = buf.cap();
    if start >= cap {
      self.rx = Some(buf);
      return Err(SmtpError::Protocol(
        "line exceeds buffer capacity".to_owned(),
      ));
    }
    let slice = match Slice::new_mut_keep(buf, start, cap) {
      Ok(slice) => slice,
      Err((_err, returned)) => {
        self.rx = Some(returned);
        return Err(SmtpError::Protocol("invalid read slice".to_owned()));
      }
    };
    let Some(io) = self.io.as_mut() else {
      return Err(SmtpError::Closed);
    };
    let (res, slice) = match timeout(step_timeout, io.read_slice(slice)).await {
      Ok(out) => out,
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    let returned = slice.into_inner();
    let n = match res {
      Ok(n) => n,
      Err(err) => {
        if !returned.is_empty() {
          self.rx = Some(returned);
        }
        return Err(err.into());
      }
    };
    if !returned.is_empty() {
      self.rx = Some(returned);
    }
    self.session_byte = self.session_byte.saturating_add(n);
    if self.session_byte > self.session_max_byte {
      return Err(SmtpError::MessageTooLarge);
    }
    Ok(n)
  }

  /// Returns unread buffered bytes.
  #[inline]
  pub(crate) fn pending(&self) -> &[u8] {
    self
      .rx
      .as_ref()
      .map_or(&[], |buf| &buf.as_slice()[self.pos..])
  }

  /// Advances the read cursor past `consumed` bytes and returns drained blocks to `pool`.
  #[inline]
  pub(crate) fn consume(&mut self, consumed: usize) {
    if let Some(buf) = self.rx.as_ref() {
      self.pos = (self.pos + consumed).min(buf.len());
      if self.pos >= buf.len() {
        self.rx = None;
        self.pos = 0;
      }
    }
  }

  /// Reads one strict CRLF-terminated UTF-8 line up to `max_len` bytes into `out`.
  ///
  /// Rejects bare `\n` and bare `\r` to prevent SMTP command/reply smuggling.
  /// Returns `Ok(false)` on clean EOF with no buffered partial line.
  pub(crate) async fn read_line_into(&mut self, max_len: usize, out: &mut String) -> Result<bool> {
    out.clear();
    let mut scanned = 0usize;
    loop {
      let pending = self.pending();
      if let Some(rel) = pending[scanned..].iter().position(|&b| b == b'\n') {
        let line_len = scanned + rel + 1;
        if line_len > max_len {
          return Err(SmtpError::Protocol("command line too long".to_owned()));
        }
        if line_len < 2 || pending[line_len - 2] != b'\r' {
          return Err(SmtpError::Protocol(
            "non-CRLF line ending rejected".to_owned(),
          ));
        }
        if pending[..line_len - 2].contains(&b'\r') {
          return Err(SmtpError::Protocol(
            "bare CR in SMTP line rejected".to_owned(),
          ));
        }
        let text = str::from_utf8(&pending[..line_len])
          .map_err(|_| SmtpError::Protocol("non-UTF-8 line".to_owned()))?;
        out.push_str(text);
        self.consume(line_len);
        return Ok(true);
      }
      // Reject a bare CR already followed by a non-LF byte before line termination arrives.
      for (idx, &b) in pending.iter().enumerate() {
        if b == b'\r' && idx + 1 < pending.len() && pending[idx + 1] != b'\n' {
          return Err(SmtpError::Protocol(
            "bare CR in SMTP line rejected".to_owned(),
          ));
        }
      }
      scanned = pending.len();
      if scanned >= max_len {
        return Err(SmtpError::Protocol("line exceeds length limit".to_owned()));
      }
      if self.fill().await? == 0 {
        if self.has_buffered_byte() {
          return Err(SmtpError::Closed);
        }
        return Ok(false);
      }
    }
  }

  /// Reads one SMTP command line bounded by [`MAX_CMD_LINE_BYTE`] into `out`.
  pub(crate) async fn read_cmd_line_into(&mut self, out: &mut String) -> Result<bool> {
    self.read_line_into(MAX_CMD_LINE_BYTE, out).await
  }

  /// Reads a single or multi-line SMTP server reply into `(code, combined_text)`.
  #[cfg(feature = "send")]
  pub(crate) async fn read_reply(&mut self) -> Result<(u16, String)> {
    let mut text = String::new();
    let mut line = String::with_capacity(128);
    let mut first_code = None;
    let mut line_cnt = 0usize;
    loop {
      if !self.read_line_into(MAX_REPLY_LINE_BYTE, &mut line).await? {
        return Err(SmtpError::Closed);
      }
      line_cnt += 1;
      if line_cnt > MAX_REPLY_LINES {
        return Err(SmtpError::Protocol(
          "SMTP multi-line reply exceeds line limit".to_owned(),
        ));
      }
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
      let add_len = msg.len() + usize::from(!text.is_empty());
      if text.len().saturating_add(add_len) > MAX_REPLY_TOTAL_BYTE {
        return Err(SmtpError::Protocol(
          "SMTP multi-line reply exceeds byte limit".to_owned(),
        ));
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

  /// Writes all bytes in `data` within `step_timeout`.
  pub(crate) async fn write_all(&mut self, data: &[u8]) -> Result<()> {
    let step_timeout = self.step_timeout()?;
    let Some(io) = self.io.as_mut() else {
      return Err(SmtpError::Closed);
    };
    match timeout(step_timeout, io.write_all_pooled(&self.pool, data)).await {
      Ok(res) => res,
      Err(_elapsed) => Err(SmtpError::Timeout),
    }
  }

  /// Upgrades a plaintext server connection to TLS using a fixed config.
  pub(crate) async fn upgrade_server_fixed(&mut self, cfg: &SharedCfg<ServerConfig>) -> Result<()> {
    let step_timeout = self.step_timeout()?;
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let acceptor = TlsAcceptor::new(SharedCfg::clone(cfg), Rc::clone(&self.pool));
    let tls = match timeout(step_timeout, acceptor.accept(tcp)).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx = None;
    self.pos = 0;
    self.io = Some(SmtpStream::Tls(tls));
    Ok(())
  }

  /// Upgrades a plaintext server connection to TLS with dynamic SNI selection.
  pub(crate) async fn upgrade_server_store<L: CertLoader, C: Clock>(
    &mut self,
    store: &CertStore<L, C>,
  ) -> Result<()> {
    let step_timeout = self.step_timeout()?;
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let handshake =
      TlsAcceptor::accept_with_resolver(&self.pool, tcp, async |sni| store.resolve_tcp(sni).await);
    let tls = match timeout(step_timeout, handshake).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx = None;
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
  ) -> Result<()> {
    let step_timeout = self.step_timeout()?;
    let Some(SmtpStream::Plain(tcp)) = self.io.take() else {
      return Err(SmtpError::Protocol("TLS already active".to_owned()));
    };
    let connector = TlsConnector::new(SharedCfg::clone(cfg), Rc::clone(&self.pool));
    let tls = match timeout(step_timeout, connector.connect(server_name, tcp)).await {
      Ok(Ok(stream)) => stream,
      Ok(Err(err)) => return Err(SmtpError::Tls(err)),
      Err(_elapsed) => return Err(SmtpError::Timeout),
    };
    self.rx = None;
    self.pos = 0;
    self.io = Some(SmtpStream::Tls(tls));
    Ok(())
  }
}

/// Retries transient listener accept errors through one listener-owned backoff.
#[cfg(any(feature = "recv", feature = "send"))]
async fn accept_step<D: TcpDriver>(
  listener: &TcpListener<D>,
  accept_backoff: &AcceptBackoff,
) -> IoResult<(TcpStream<D>, SocketAddr)> {
  loop {
    match listener.accept().await {
      Ok(conn) => {
        accept_backoff.reset();
        return Ok(conn);
      }
      Err(err) => retry_accept_with(err, accept_backoff).await?,
    }
  }
}

/// Accepts connections concurrently on the local `hio_exec` scheduler until `stop` fires.
#[cfg(any(feature = "recv", feature = "send"))]
pub(crate) async fn run_accept_loop<D, F, Fut>(
  listener: TcpListener<D>,
  stop: &AbortToken,
  mut spawn_conn: F,
) -> Result<()>
where
  D: TcpDriver + 'static,
  F: FnMut(TcpStream<D>, SocketAddr) -> Fut,
  Fut: Future<Output = ()> + 'static,
{
  let gate = Rc::new(Gate::new());
  let accept_backoff = AcceptBackoff::new();
  loop {
    match select(stop.aborted(), accept_step(&listener, &accept_backoff)).await {
      Either::Left(()) => break,
      Either::Right(Ok((stream, peer))) => {
        let Ok(guard) = gate.enter_owned() else {
          break;
        };
        let conn_stop = stop.clone();
        let conn_fut = spawn_conn(stream, peer);
        if let Err(err) = try_spawn_local(async move {
          let _guard = guard;
          let _ = select(conn_stop.aborted(), conn_fut).await;
        }) {
          return Err(SmtpError::Protocol(format!(
            "failed to spawn SMTP connection task for {peer}: {err}"
          )));
        }
      }
      Either::Right(Err(err)) => return Err(SmtpError::Io(err)),
    }
  }
  let _ = listener.close().await;
  let _ = gate.close().await;
  Ok(())
}
