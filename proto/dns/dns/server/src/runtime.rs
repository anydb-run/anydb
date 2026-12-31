//! Socket adoption and `hio_dns::DnsServer` UDP/TCP runtime adapters.

use std::net::{TcpListener as StdTcpListener, UdpSocket as StdUdpSocket};

use hio_dns::{DnsServer, DnsServerCfg, DnsZoneSpi};
use hio_net::NetCore;
use hio_sync::AbortToken;
use hio_tcp::TcpListener;
use hio_trait::{NetStdDriver, TcpDriver, UdpDriver};
use hio_udp::UdpSock;

use crate::{
  config::DnsServerConfig,
  error::{Error, Result},
};

/// Converts the AnyDB DNS configuration into an `hio_dns` server configuration.
#[must_use]
pub fn runtime_cfg(cfg: &DnsServerConfig) -> DnsServerCfg {
  DnsServerCfg {
    max_udp_payload: cfg.max_udp_payload,
    rrl_per_sec: cfg.rrl_per_sec,
    ..DnsServerCfg::default()
  }
}

/// Adopts one pre-bound UDP socket, such as a systemd port-53 descriptor.
pub fn adopt_udp<D: NetStdDriver + UdpDriver>(
  core: NetCore<D>,
  sock: StdUdpSocket,
) -> Result<UdpSock<D>> {
  UdpSock::from_std(core, sock).map_err(|err| Error::Socket(err.to_string()))
}

/// Adopts one pre-bound TCP listener, such as a systemd port-53 descriptor.
pub fn adopt_tcp<D: NetStdDriver + TcpDriver>(
  core: NetCore<D>,
  listener: StdTcpListener,
) -> Result<TcpListener<D>> {
  TcpListener::from_std(core, listener).map_err(|err| Error::Socket(err.to_string()))
}

/// Serves one authoritative UDP socket until `stop` is triggered.
pub async fn serve_udp<D: UdpDriver, Z: DnsZoneSpi>(
  sock: UdpSock<D>,
  zone: &Z,
  cfg: &DnsServerConfig,
  stop: &AbortToken,
) -> Result<()> {
  DnsServer::<D, Z>::serve_udp(sock, zone, runtime_cfg(cfg), stop)
    .await
    .map_err(Error::from)
}

/// Serves one authoritative DNS-over-TCP listener until `stop` is triggered.
pub async fn serve_tcp<D: TcpDriver, Z: DnsZoneSpi>(
  listener: TcpListener<D>,
  zone: &Z,
  cfg: &DnsServerConfig,
  stop: &AbortToken,
) -> Result<()> {
  DnsServer::<D, Z>::serve_tcp(listener, zone, runtime_cfg(cfg), stop)
    .await
    .map_err(Error::from)
}
