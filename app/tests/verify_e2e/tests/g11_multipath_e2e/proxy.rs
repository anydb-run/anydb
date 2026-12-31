//! Multi-client UDP forwarding, delay injection, and blackhole proxy for E2E multipath tests.

use core::time::Duration;
use std::{
  collections::{BTreeMap, VecDeque},
  io::ErrorKind,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
  },
  thread::{self, JoinHandle},
  time::Instant,
};

struct ProxyShared {
  active: AtomicBool,
  stop: AtomicBool,
  exited: AtomicBool,
  loop_seq: AtomicU64,
  delay_us: AtomicU64,
  tx_packets: AtomicU64,
  #[cfg(feature = "quic-mtls")]
  rx_packets: AtomicU64,
}

/// Userspace UDP proxy sitting between RPC clients and a node's peer listener.
///
/// Tracks per-direction packet counts, injects symmetric one-way latency when configured,
/// and supports instantaneous link blackholing without terminating the target process.
pub(super) struct UdpPathProxy {
  front_addr: SocketAddr,
  shared: Arc<ProxyShared>,
  worker: Option<JoinHandle<()>>,
}

struct PendingPacket {
  due: Instant,
  client_addr: SocketAddr,
  bytes: Vec<u8>,
}

fn loopback_for(target: SocketAddr) -> IpAddr {
  match target {
    SocketAddr::V4(_) => IpAddr::V4(Ipv4Addr::LOCALHOST),
    SocketAddr::V6(_) => IpAddr::V6(Ipv6Addr::LOCALHOST),
  }
}

fn bind_back_socket(target: SocketAddr) -> Option<UdpSocket> {
  let sock = UdpSocket::bind(SocketAddr::new(loopback_for(target), 0)).ok()?;
  sock.set_nonblocking(true).ok()?;
  sock.connect(target).ok()?;
  Some(sock)
}

const MAX_DRAIN_PER_TICK: usize = 64;

fn proxy_loop(front: UdpSocket, target: SocketAddr, shared: Arc<ProxyShared>) {
  let mut peers: BTreeMap<SocketAddr, UdpSocket> = BTreeMap::new();
  let mut to_srv: VecDeque<PendingPacket> = VecDeque::new();
  let mut to_cli: VecDeque<PendingPacket> = VecDeque::new();
  let mut buf = [0_u8; 4096];

  while !shared.stop.load(Ordering::Acquire) {
    let delay = Duration::from_micros(shared.delay_us.load(Ordering::Relaxed));
    let mut did_work = false;

    for _ in 0..MAX_DRAIN_PER_TICK {
      match front.recv_from(&mut buf) {
        Ok((n, cli_addr)) => {
          did_work = true;
          if !shared.active.load(Ordering::Acquire) {
            continue;
          }
          if !peers.contains_key(&cli_addr)
            && let Some(sock) = bind_back_socket(target)
          {
            peers.insert(cli_addr, sock);
          }
          if delay.is_zero() {
            if shared.active.load(Ordering::Acquire)
              && let Some(back) = peers.get(&cli_addr)
              && back.send(&buf[..n]).is_ok()
            {
              shared.tx_packets.fetch_add(1, Ordering::Relaxed);
            }
          } else {
            to_srv.push_back(PendingPacket {
              due: Instant::now() + delay,
              client_addr: cli_addr,
              bytes: buf[..n].to_vec(),
            });
          }
        }
        Err(err) if err.kind() == ErrorKind::WouldBlock => break,
        Err(_) => break,
      }
    }

    for (&cli_addr, back) in &peers {
      for _ in 0..MAX_DRAIN_PER_TICK {
        match back.recv(&mut buf) {
          Ok(n) => {
            did_work = true;
            if !shared.active.load(Ordering::Acquire) {
              continue;
            }
            if delay.is_zero() {
              if shared.active.load(Ordering::Acquire) && front.send_to(&buf[..n], cli_addr).is_ok()
              {
                #[cfg(feature = "quic-mtls")]
                shared.rx_packets.fetch_add(1, Ordering::Relaxed);
              }
            } else {
              to_cli.push_back(PendingPacket {
                due: Instant::now() + delay,
                client_addr: cli_addr,
                bytes: buf[..n].to_vec(),
              });
            }
          }
          Err(err) if err.kind() == ErrorKind::WouldBlock => break,
          Err(_) => break,
        }
      }
    }

    if !shared.active.load(Ordering::Acquire) {
      to_srv.clear();
      to_cli.clear();
    } else {
      let now = Instant::now();
      while let Some(front_item) = to_srv.front() {
        if front_item.due > now {
          break;
        }
        if let Some(item) = to_srv.pop_front() {
          did_work = true;
          if shared.active.load(Ordering::Acquire)
            && let Some(back) = peers.get(&item.client_addr)
            && back.send(&item.bytes).is_ok()
          {
            shared.tx_packets.fetch_add(1, Ordering::Relaxed);
          }
        }
      }

      while let Some(front_item) = to_cli.front() {
        if front_item.due > now {
          break;
        }
        if let Some(item) = to_cli.pop_front() {
          did_work = true;
          if shared.active.load(Ordering::Acquire)
            && front.send_to(&item.bytes, item.client_addr).is_ok()
          {
            #[cfg(feature = "quic-mtls")]
            shared.rx_packets.fetch_add(1, Ordering::Relaxed);
          }
        }
      }
    }

    shared.loop_seq.fetch_add(1, Ordering::Release);

    if !did_work {
      let pause = if to_srv.is_empty() && to_cli.is_empty() {
        Duration::from_micros(300)
      } else {
        Duration::from_micros(200)
      };
      thread::sleep(pause);
    }
  }

  shared.exited.store(true, Ordering::Release);
}

impl UdpPathProxy {
  /// Spawns a proxy bound on an ephemeral loopback port forwarding to `target`.
  pub(super) fn new(target: SocketAddr, delay: Duration) -> Result<Self, String> {
    let front = UdpSocket::bind(SocketAddr::new(loopback_for(target), 0))
      .map_err(|err| format!("bind udp proxy front: {err}"))?;
    Self::from_socket(front, target, delay)
  }

  /// Spawns a pair of proxies bound on contiguous ports `(P, P + 1)` targeting `(target, target + 1)`.
  pub(super) fn new_contiguous_pair(
    target_base: SocketAddr,
    delay: Duration,
  ) -> Result<(Self, Self), String> {
    let ip = loopback_for(target_base);
    for _ in 0..64 {
      let s0 =
        UdpSocket::bind(SocketAddr::new(ip, 0)).map_err(|err| format!("bind udp pair 0: {err}"))?;
      let port = s0
        .local_addr()
        .map_err(|err| format!("udp pair local_addr: {err}"))?
        .port();
      if port == u16::MAX {
        continue;
      }
      if let Ok(s1) = UdpSocket::bind(SocketAddr::new(ip, port + 1)) {
        let target_obj = SocketAddr::new(target_base.ip(), target_base.port().saturating_add(1));
        let p0 = Self::from_socket(s0, target_base, delay)?;
        let p1 = Self::from_socket(s1, target_obj, delay)?;
        return Ok((p0, p1));
      }
    }
    Err(format!(
      "failed to bind two contiguous UDP proxy ports on {ip}"
    ))
  }

  /// Spawns a triple of proxies bound on contiguous ports `(P, P + 1, P + 2)` targeting
  /// `(target, target + 1, target + 2)` for KV, Obj, and Witness services.
  #[cfg(feature = "quic-mtls")]
  pub(super) fn new_contiguous_triple(
    target_base: SocketAddr,
    delay: Duration,
  ) -> Result<(Self, Self, Self), String> {
    let ip = loopback_for(target_base);
    for _ in 0..64 {
      let s0 = UdpSocket::bind(SocketAddr::new(ip, 0))
        .map_err(|err| format!("bind udp triple 0: {err}"))?;
      let port = s0
        .local_addr()
        .map_err(|err| format!("udp triple local_addr: {err}"))?
        .port();
      if port > u16::MAX - 2 {
        continue;
      }
      if let (Ok(s1), Ok(s2)) = (
        UdpSocket::bind(SocketAddr::new(ip, port + 1)),
        UdpSocket::bind(SocketAddr::new(ip, port + 2)),
      ) {
        let target_obj = SocketAddr::new(target_base.ip(), target_base.port().saturating_add(1));
        let target_wit = SocketAddr::new(target_base.ip(), target_base.port().saturating_add(2));
        let p0 = Self::from_socket(s0, target_base, delay)?;
        let p1 = Self::from_socket(s1, target_obj, delay)?;
        let p2 = Self::from_socket(s2, target_wit, delay)?;
        return Ok((p0, p1, p2));
      }
    }
    Err(format!(
      "failed to bind three contiguous UDP proxy ports on {ip}"
    ))
  }

  /// Wraps an already-bound `front` socket forwarding to `target`.
  pub(super) fn from_socket(
    front: UdpSocket,
    target: SocketAddr,
    delay: Duration,
  ) -> Result<Self, String> {
    let front_addr = front
      .local_addr()
      .map_err(|err| format!("proxy front local_addr: {err}"))?;
    front
      .set_nonblocking(true)
      .map_err(|err| format!("proxy front nonblocking: {err}"))?;
    let delay_us = u64::try_from(delay.as_micros()).unwrap_or(u64::MAX);
    let shared = Arc::new(ProxyShared {
      active: AtomicBool::new(true),
      stop: AtomicBool::new(false),
      exited: AtomicBool::new(false),
      loop_seq: AtomicU64::new(0),
      delay_us: AtomicU64::new(delay_us),
      tx_packets: AtomicU64::new(0),
      #[cfg(feature = "quic-mtls")]
      rx_packets: AtomicU64::new(0),
    });
    let worker_shared = Arc::clone(&shared);
    let worker = thread::Builder::new()
      .name(format!("g11_udp_proxy_{}", front_addr.port()))
      .spawn(move || proxy_loop(front, target, worker_shared))
      .map_err(|err| format!("spawn udp proxy thread: {err}"))?;
    Ok(Self {
      front_addr,
      shared,
      worker: Some(worker),
    })
  }

  pub(super) const fn front_addr(&self) -> SocketAddr {
    self.front_addr
  }

  pub(super) fn set_active(&self, active: bool) {
    self.shared.active.store(active, Ordering::SeqCst);
  }

  /// Waits until the proxy worker completes two full outer loop iterations after `set_active(false)`,
  /// guaranteeing no in-flight packet can still update `tx_packets` or `rx_packets`.
  pub(super) fn wait_quiesced(&self) -> Result<(), String> {
    let target_seq = self
      .shared
      .loop_seq
      .load(Ordering::Acquire)
      .saturating_add(2);
    let deadline = Instant::now() + Duration::from_secs(2);
    while !self.shared.stop.load(Ordering::Acquire)
      && !self.shared.exited.load(Ordering::Acquire)
      && self.shared.loop_seq.load(Ordering::Acquire) < target_seq
    {
      if Instant::now() >= deadline {
        return Err(format!(
          "udp proxy {} did not quiesce within 2s",
          self.front_addr
        ));
      }
      thread::sleep(Duration::from_micros(100));
    }
    Ok(())
  }

  pub(super) fn tx_packets(&self) -> u64 {
    self.shared.tx_packets.load(Ordering::Acquire)
  }

  #[cfg(feature = "quic-mtls")]
  pub(super) fn rx_packets(&self) -> u64 {
    self.shared.rx_packets.load(Ordering::Acquire)
  }
}

impl Drop for UdpPathProxy {
  fn drop(&mut self) {
    self.shared.stop.store(true, Ordering::Release);
    if let Some(worker) = self.worker.take() {
      let _ = worker.join();
    }
  }
}
