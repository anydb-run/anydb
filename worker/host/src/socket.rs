//! Outbound TCP, direct TLS, and STARTTLS sockets built on `hio_tcp` + `hio_tls`.

use std::{
  mem,
  net::{IpAddr, SocketAddr},
  time::Duration,
};

use anydb_spi_worker::{SocketHost, SocketStream, WorkerErr, WorkerResult};
use hio_buf::WriteRentExt;
use hio_dns::{CONNECT_DELAY, interleave_addr_li, race_connect};
use hio_exec::timeout;
use hio_tcp::TcpStream as HioTcpStream;
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use crate::{
  egress::{EgressDeadline, EgressPolicy, approve_egress_host},
  rt::{PlatDriver, try_current_net_core},
};

type TcpStream = HioTcpStream<PlatDriver>;

/// Caps per-call zero-filled read buffer allocation to bound adversarial `max_len` requests.
const MAX_READ_CHUNK: usize = 64 * 1024;

enum InnerStream {
  Plain(TcpStream),
  Tls(Box<TlsStream<TcpStream>>),
}

/// Duplex TCP or TLS socket stream supporting half-close, STARTTLS upgrade,
/// and reusable internal I/O buffers.
pub struct HioSocketStream {
  inner: InnerStream,
  tls: Option<TlsConnector>,
  read_buf: Vec<u8>,
  write_buf: Vec<u8>,
}

async fn write_and_flush_stream<S: AsyncWriteRent>(
  stream: &mut S,
  owned: Vec<u8>,
  deadline: EgressDeadline,
) -> (WorkerResult<()>, Vec<u8>) {
  let Ok(write_remain) = deadline.remaining() else {
    return (Err(WorkerErr::Timeout), owned);
  };
  let Ok((res, returned)) = timeout(write_remain, stream.write_all(owned)).await else {
    return (Err(WorkerErr::Timeout), Vec::new());
  };
  if let Err(err) = res {
    return (Err(WorkerErr::Io(err.to_string().into())), returned);
  }
  let Ok(flush_remain) = deadline.remaining() else {
    return (Err(WorkerErr::Timeout), returned);
  };
  match timeout(flush_remain, stream.flush()).await {
    Ok(Ok(())) => (Ok(()), returned),
    Ok(Err(err)) => (Err(WorkerErr::Io(err.to_string().into())), returned),
    Err(_) => (Err(WorkerErr::Timeout), returned),
  }
}

impl SocketStream for HioSocketStream {
  async fn read(&mut self, max_len: usize, dur: Duration) -> WorkerResult<Vec<u8>> {
    if max_len == 0 {
      return Ok(Vec::new());
    }
    let mut buf = mem::take(&mut self.read_buf);
    buf.resize(max_len.min(MAX_READ_CHUNK), 0);
    let (res, returned) = match &mut self.inner {
      InnerStream::Plain(s) => timeout(dur, s.read(buf))
        .await
        .map_err(|_| WorkerErr::Timeout)?,
      InnerStream::Tls(s) => timeout(dur, s.read(buf))
        .await
        .map_err(|_| WorkerErr::Timeout)?,
    };
    let n = match res {
      Ok(n) => n,
      Err(err) => {
        self.read_buf = returned;
        return Err(WorkerErr::Io(err.to_string().into()));
      }
    };
    let out = returned[..n].to_vec();
    self.read_buf = returned;
    Ok(out)
  }

  async fn write_all(&mut self, buf: &[u8], dur: Duration) -> WorkerResult<()> {
    let deadline = EgressDeadline::new(dur);
    let mut owned = mem::take(&mut self.write_buf);
    owned.clear();
    owned.extend_from_slice(buf);
    let (res, returned) = match &mut self.inner {
      InnerStream::Plain(s) => write_and_flush_stream(s, owned, deadline).await,
      InnerStream::Tls(s) => write_and_flush_stream(s.as_mut(), owned, deadline).await,
    };
    self.write_buf = returned;
    res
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
      read_buf: self.read_buf,
      write_buf: self.write_buf,
    })
  }
}

/// Outbound socket dialer enforcing [`EgressPolicy`] over `hio_tcp` and `hio_tls`.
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

  async fn connect_tcp_budget(
    &self,
    host: &str,
    port: u16,
    deadline: EgressDeadline,
  ) -> WorkerResult<HioSocketStream> {
    let addr_li = approve_egress_host(&self.egress, host, deadline).await?;
    let remain = deadline.remaining()?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let tcp = if let Ok(ip) = bare.parse::<IpAddr>() {
      timeout(
        remain,
        TcpStream::connect(try_current_net_core()?, SocketAddr::new(ip, port)),
      )
      .await
      .map_err(|_| WorkerErr::Timeout)?
      .map_err(|err| WorkerErr::Io(err.to_string().into()))?
    } else {
      let mut v6_li = Vec::new();
      let mut v4_li = Vec::new();
      for ip in addr_li {
        match ip {
          IpAddr::V4(_) => v4_li.push(ip),
          IpAddr::V6(_) => v6_li.push(ip),
        }
      }
      let sock_li = interleave_addr_li(&v6_li, &v4_li, port);
      let core = try_current_net_core()?;
      timeout(
        remain,
        race_connect(sock_li, CONNECT_DELAY, move |addr| {
          let core = core.clone();
          async move { TcpStream::connect(core, addr).await }
        }),
      )
      .await
      .map_err(|_| WorkerErr::Timeout)?
      .map_err(|err| WorkerErr::Io(err.to_string().into()))?
    };
    Ok(HioSocketStream {
      inner: InnerStream::Plain(tcp),
      tls: self.tls.clone(),
      read_buf: Vec::new(),
      write_buf: Vec::new(),
    })
  }
}

/// Interleaves approved addresses per RFC 8305 family preference (IPv6 first, alternating IPv4).
pub fn interleave_addrs_rfc8305(addr_li: impl IntoIterator<Item = IpAddr>) -> Vec<IpAddr> {
  let (v6, v4): (Vec<_>, Vec<_>) = addr_li.into_iter().partition(IpAddr::is_ipv6);
  interleave_addr_li(&v6, &v4, 0)
    .into_iter()
    .map(|addr| addr.ip())
    .collect()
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
