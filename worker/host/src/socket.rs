//! Outbound TCP, direct TLS, and STARTTLS sockets built on `hio::tcp` + `hio_tls`.

use std::{
  net::{IpAddr, SocketAddr},
  time::Duration,
};

use anydb_spi_worker::{SocketHost, SocketStream, WorkerErr, WorkerResult};
use hio::{
  dns::AddrQType,
  tcp::{self, TcpStream},
};
use hio_buf::WriteRentExt;
use hio_exec::timeout;
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use crate::egress::{EgressDeadline, EgressPolicy};

enum InnerStream {
  Plain(TcpStream),
  Tls(Box<TlsStream<TcpStream>>),
}

/// Duplex TCP or TLS socket stream supporting half-close and STARTTLS upgrade.
pub struct HioSocketStream {
  inner: InnerStream,
  tls: Option<TlsConnector>,
}

impl SocketStream for HioSocketStream {
  async fn read(&mut self, max_len: usize, dur: Duration) -> WorkerResult<Vec<u8>> {
    if max_len == 0 {
      return Ok(Vec::new());
    }
    let buf = vec![0_u8; max_len];
    let (res, mut out) = match &mut self.inner {
      InnerStream::Plain(s) => timeout(dur, s.read(buf))
        .await
        .map_err(|_| WorkerErr::Timeout)?,
      InnerStream::Tls(s) => timeout(dur, s.read(buf))
        .await
        .map_err(|_| WorkerErr::Timeout)?,
    };
    let n = res.map_err(|e| WorkerErr::Io(e.to_string().into()))?;
    out.truncate(n);
    Ok(out)
  }

  async fn write_all(&mut self, buf: &[u8], dur: Duration) -> WorkerResult<()> {
    let owned = buf.to_vec();
    match &mut self.inner {
      InnerStream::Plain(s) => {
        let (res, _) = timeout(dur, s.write_all(owned))
          .await
          .map_err(|_| WorkerErr::Timeout)?;
        res.map_err(|e| WorkerErr::Io(e.to_string().into()))?;
        timeout(dur, s.flush())
          .await
          .map_err(|_| WorkerErr::Timeout)?
          .map_err(|e| WorkerErr::Io(e.to_string().into()))?;
      }
      InnerStream::Tls(s) => {
        let (res, _) = timeout(dur, s.write_all(owned))
          .await
          .map_err(|_| WorkerErr::Timeout)?;
        res.map_err(|e| WorkerErr::Io(e.to_string().into()))?;
        timeout(dur, s.flush())
          .await
          .map_err(|_| WorkerErr::Timeout)?
          .map_err(|e| WorkerErr::Io(e.to_string().into()))?;
      }
    }
    Ok(())
  }

  async fn shutdown_write(&mut self) -> WorkerResult<()> {
    match &mut self.inner {
      InnerStream::Plain(s) => s
        .shutdown()
        .await
        .map_err(|e| WorkerErr::Io(e.to_string().into())),
      InnerStream::Tls(s) => s
        .shutdown()
        .await
        .map_err(|e| WorkerErr::Io(e.to_string().into())),
    }
  }

  async fn upgrade_tls(self, server_name: &str, dur: Duration) -> WorkerResult<Self> {
    let connector = self
      .tls
      .clone()
      .ok_or_else(|| WorkerErr::InvalidState(Box::from("TLS connector not configured")))?;
    let tcp = match self.inner {
      InnerStream::Plain(s) => s,
      InnerStream::Tls(_) => {
        return Err(WorkerErr::InvalidState(Box::from(
          "stream already upgraded to TLS",
        )));
      }
    };
    let tls_stream = timeout(dur, connector.connect(server_name, tcp))
      .await
      .map_err(|_| WorkerErr::Timeout)?
      .map_err(|e| WorkerErr::Io(e.to_string().into()))?;
    Ok(Self {
      inner: InnerStream::Tls(Box::new(tls_stream)),
      tls: self.tls,
    })
  }
}

/// Outbound socket dialer enforcing [`EgressPolicy`] over `hio::tcp` and `hio_tls`.
#[derive(Clone)]
pub struct HioSocketHost {
  egress: EgressPolicy,
  tls: Option<TlsConnector>,
}

impl HioSocketHost {
  /// Constructs a plain-TCP dialer enforcing `egress`.
  pub fn new(egress: EgressPolicy) -> Self {
    Self { egress, tls: None }
  }

  /// Attaches a `hio_tls::TlsConnector` enabling direct TLS and STARTTLS.
  pub fn with_tls(mut self, tls: TlsConnector) -> Self {
    self.tls = Some(tls);
    self
  }

  async fn approve_host(&self, host: &str, deadline: EgressDeadline) -> WorkerResult<Vec<IpAddr>> {
    self.egress.check_host(host)?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>() {
      self.egress.check_ip(ip)?;
      return Ok(vec![ip]);
    }
    let resolver = hio::current_resolver();
    let mut addr_li = Vec::new();
    let mut last_err = None;
    for qtype in [AddrQType::A, AddrQType::Aaaa] {
      let remain = deadline.remaining()?;
      let out = timeout(remain, resolver.resolve(host, qtype))
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      match out {
        Ok(found) => {
          for ip in found {
            if !addr_li.contains(&ip) {
              addr_li.push(ip);
            }
          }
          if !addr_li.is_empty() {
            break;
          }
        }
        Err(err) => last_err = Some(err),
      }
    }
    if addr_li.is_empty() {
      let msg = last_err
        .map(|err| err.to_string())
        .unwrap_or_else(|| String::from("no resolved address"));
      return Err(WorkerErr::Io(
        format!("resolve `{host}` failed: {msg}").into(),
      ));
    }
    self.egress.check_resolved(host, &addr_li)?;
    Ok(addr_li)
  }

  async fn connect_tcp_budget(
    &self,
    host: &str,
    port: u16,
    deadline: EgressDeadline,
  ) -> WorkerResult<HioSocketStream> {
    let addr_li = self.approve_host(host, deadline).await?;
    let mut last_err = None;
    for ip in addr_li {
      let remain = deadline.remaining()?;
      let out = timeout(remain, tcp::connect(SocketAddr::new(ip, port)))
        .await
        .map_err(|_| WorkerErr::Timeout)?;
      match out {
        Ok(tcp) => {
          return Ok(HioSocketStream {
            inner: InnerStream::Plain(tcp),
            tls: self.tls.clone(),
          });
        }
        Err(err) => last_err = Some(err),
      }
    }
    let msg = last_err
      .map(|err| err.to_string())
      .unwrap_or_else(|| String::from("no approved address"));
    Err(WorkerErr::Io(msg.into()))
  }
}

impl SocketHost for HioSocketHost {
  type Stream = HioSocketStream;

  async fn connect_tcp(&self, host: &str, port: u16, dur: Duration) -> WorkerResult<Self::Stream> {
    let deadline = EgressDeadline::new(dur);
    self.connect_tcp_budget(host, port, deadline).await
  }

  async fn connect_tls(&self, host: &str, port: u16, dur: Duration) -> WorkerResult<Self::Stream> {
    let deadline = EgressDeadline::new(dur);
    let plain = self.connect_tcp_budget(host, port, deadline).await?;
    let remain = deadline.remaining()?;
    plain.upgrade_tls(host, remain).await
  }
}
