//! Outbound TCP, direct TLS, and STARTTLS sockets built on `hio_tcp` + `hio_tls`.

use std::{
  mem,
  net::{IpAddr, SocketAddr},
  time::Duration,
};

use anydb_spi_worker::{SocketHost, SocketStream, WorkerErr, WorkerResult};
use hio_buf::WriteRentExt;
use hio_dns::{
  AddrList, AddrQType, DnsCache, DnsCfg, QueryKey, Resolver, connect_happy_with, interleave_addr_li,
};
use hio_exec::timeout;
use hio_tcp::TcpStream as HioTcpStream;
use hio_tls::{TlsConnector, TlsStream};
use hio_trait::{AsyncReadRent, AsyncWriteRent};

use crate::{
  egress::{EgressDeadline, EgressPolicy, approve_egress_host},
  rt::{PlatDriver, try_current_net_core},
};

type TcpStream = HioTcpStream<PlatDriver>;

/// TTL of the approved address snapshot seeded into the Happy Eyeballs resolver.
const APPROVED_DNS_TTL_SEC: u32 = 30;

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

impl SocketStream for HioSocketStream {
  async fn read(&mut self, max_len: usize, dur: Duration) -> WorkerResult<Vec<u8>> {
    if max_len == 0 {
      return Ok(Vec::new());
    }
    let mut buf = mem::take(&mut self.read_buf);
    buf.resize(max_len, 0);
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
    let mut owned = mem::take(&mut self.write_buf);
    owned.clear();
    owned.extend_from_slice(buf);
    match &mut self.inner {
      InnerStream::Plain(s) => {
        let (res, returned) = timeout(dur, s.write_all(owned))
          .await
          .map_err(|_| WorkerErr::Timeout)?;
        self.write_buf = returned;
        res.map_err(|e| WorkerErr::Io(e.to_string().into()))?;
        timeout(dur, s.flush())
          .await
          .map_err(|_| WorkerErr::Timeout)?
          .map_err(|e| WorkerErr::Io(e.to_string().into()))?;
      }
      InnerStream::Tls(s) => {
        let (res, returned) = timeout(dur, s.write_all(owned))
          .await
          .map_err(|_| WorkerErr::Timeout)?;
        self.write_buf = returned;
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
      let mut v4_li = AddrList::new();
      let mut v6_li = AddrList::new();
      for ip in addr_li.iter().copied() {
        match ip {
          IpAddr::V4(_) => v4_li.push(ip),
          IpAddr::V6(_) => v6_li.push(ip),
        }
      }
      let cache = DnsCache::new(addr_li.len().max(2));
      let k4 = QueryKey::new(host, AddrQType::A)
        .map_err(|err| WorkerErr::Io(format!("invalid host `{host}`: {err}").into()))?;
      let k6 = QueryKey::new(host, AddrQType::Aaaa)
        .map_err(|err| WorkerErr::Io(format!("invalid host `{host}`: {err}").into()))?;
      cache.insert(k4, v4_li, APPROVED_DNS_TTL_SEC);
      cache.insert(k6, v6_li, APPROVED_DNS_TTL_SEC);
      let core = try_current_net_core()?;
      let resolver = Resolver::with_cache(core.clone(), DnsCfg::new(), cache);
      let (tcp, _peer) = timeout(
        remain,
        connect_happy_with(&resolver, host, port, move |addr| {
          let core = core.clone();
          async move { TcpStream::connect(core, addr).await }
        }),
      )
      .await
      .map_err(|_| WorkerErr::Timeout)?
      .map_err(|err| WorkerErr::Io(err.to_string().into()))?;
      tcp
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
