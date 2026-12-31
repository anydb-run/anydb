//! Datagram endpoints: bind, send, receive and coalescing.

use std::{io, net::SocketAddr};

use hio_trait::{ErrorKind, IoError, IoResult, UdpPktMeta, batch_send_cnt};

use super::*;
use crate::error::err;

impl MockNet {
  /// Binds a datagram endpoint to `addr`.
  pub(crate) fn udp_bind(&mut self, ep_id: u64, addr: SocketAddr) -> IoResult<()> {
    let domain = {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Udp(udp) = &ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      if ep.domain != Domain::from_addr(addr) {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      }
      if udp.local_addr.is_some() {
        return Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE));
      }
      // A datagram endpoint keeps its bound address in its own state; the port
      // bucket of its family and port is the only list that can collide.
      let taken = addr.port() != 0
        && self.udp_port_map.get(&port_key(addr)).is_some_and(|li| {
          li.iter().any(|&id| {
            let other = &self.ep_map[&id];
            let EpKind::Udp(other_udp) = &other.kind else {
              return false;
            };
            other_udp
              .local_addr
              .is_some_and(|bound| addr_overlap(bound, addr))
              && !(ep.cfg.reuse_addr && other.cfg.reuse_addr)
          })
        });
      if taken {
        return Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE));
      }
      ep.domain
    };
    let bound = if addr.port() == 0 {
      self.next_udp_addr(domain)?
    } else {
      addr
    };
    self.bind_udp_local(ep_id, bound);
    Ok(())
  }

  /// Fixes the default destination of a datagram endpoint.
  pub(crate) fn udp_connect(&mut self, ep_id: u64, addr: SocketAddr) -> IoResult<()> {
    // The kernel validates the family before it autobinds, so a rejected
    // connect must leave the endpoint unbound.
    {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Udp(_) = &ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      if ep.domain != Domain::from_addr(addr) {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      }
    }
    // `connect(2)` allocates a local port for an unbound datagram socket and
    // keeps the datagrams already queued, so it shares the send-path autobind
    // and never touches the receive queue.
    self.udp_src_addr(ep_id)?;
    let Some(ep) = self.ep_map.get_mut(&ep_id) else {
      return Err(err(io::ErrorKind::NotConnected, TXT_NO_EP));
    };
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    udp.peer_addr = Some(addr);
    Ok(())
  }

  /// Destination a connected datagram endpoint sends to.
  pub(crate) fn udp_peer(&self, ep_id: u64) -> IoResult<SocketAddr> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    udp
      .peer_addr
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_PIPE))
  }

  /// Local address of a datagram endpoint.
  pub(crate) fn udp_local_addr(&self, ep_id: u64) -> IoResult<SocketAddr> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    udp
      .local_addr
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NOT_BOUND))
  }

  /// Selects datagram coalescing on receive.
  pub(crate) fn set_gro(&mut self, ep_id: u64, enabled: bool) -> IoResult<()> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    udp.gro = enabled;
    Ok(())
  }

  /// Largest coalesced segment payload of a datagram endpoint.
  pub(crate) fn gso_max_seg(&self, ep_id: u64) -> u16 {
    match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => udp.gso_max_seg,
      _ => 0,
    }
  }

  /// Reports whether Don't Fragment was configured on a datagram endpoint.
  pub(crate) fn dont_frag_ok(&self, ep_id: u64) -> bool {
    self
      .ep_map
      .get(&ep_id)
      .is_some_and(|ep| ep.ty == SockType::Dgram && ep.cfg.dont_frag)
  }

  /// Sets the traffic-class byte carrying ECN bits.
  pub(crate) fn set_tos_ecn(&mut self, ep_id: u64, tos: u8) -> IoResult<()> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    udp.tos_ecn = tos;
    Ok(())
  }

  /// Whether a datagram endpoint holds a queued datagram.
  pub(crate) fn udp_recv_ready(&self, ep_id: u64) -> bool {
    match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => !udp.rx_queue.is_empty(),
      _ => true,
    }
  }

  /// Whether a connected datagram endpoint holds a queued datagram from its peer.
  ///
  /// A datagram already queued makes the connected endpoint ready: `connect(2)`
  /// keeps it, and later datagrams from other senders are filtered at input.
  /// An endpoint without a peer is reported ready so the receive surfaces
  /// `NotConnected` instead of parking forever.
  pub(crate) fn udp_recv_connected_ready(&self, ep_id: u64) -> bool {
    match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => match udp.peer_addr {
        Some(_) => !udp.rx_queue.is_empty(),
        None => true,
      },
      _ => true,
    }
  }

  /// Sender address of a datagram endpoint, binding it on first use.
  fn udp_src_addr(&mut self, ep_id: u64) -> IoResult<SocketAddr> {
    let (domain, bound) = {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Udp(udp) = &ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      (ep.domain, udp.local_addr)
    };
    match bound {
      Some(addr) => Ok(addr),
      None => {
        let addr = self.next_udp_addr(domain)?;
        self.bind_udp_local(ep_id, addr);
        Ok(addr)
      }
    }
  }

  /// Delivers one datagram to a matching bound endpoint, or drops it.
  ///
  /// Several endpoints can match an unspecified or loopback bind, so the
  /// smallest `ep_id` wins: bucket order must not decide which receive queue
  /// takes the datagram, or repeated runs would diverge.
  fn deliver(
    &mut self,
    src: SocketAddr,
    dst: SocketAddr,
    data: &[u8],
    gso_seg: u16,
    ecn: u8,
  ) -> IoResult<usize> {
    // A real host rejects an oversized datagram before it reaches the peer.
    if self.udp_max_dgram != 0 && data.len() > self.udp_max_dgram {
      return Err(IoError::new(ErrorKind::MessageTooLong));
    }
    if let Some(target) = self.find_udp(src, dst)
      && let Some(ep) = self.ep_map.get_mut(&target)
      && let EpKind::Udp(udp) = &mut ep.kind
    {
      udp.rx_queue.push_back(MockDatagram {
        data: data.to_vec(),
        src,
        gso_seg,
        ecn,
      });
    }
    Ok(data.len())
  }

  /// Sends one datagram and reports the payload byte count.
  pub(crate) fn udp_send(
    &mut self,
    ep_id: u64,
    data: &[u8],
    addr: SocketAddr,
    gso_seg: u16,
  ) -> IoResult<usize> {
    let src = self.udp_src_addr(ep_id)?;
    let ecn = match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => udp.tos_ecn,
      _ => 0,
    };
    self.deliver(src, addr, data, gso_seg, ecn)
  }

  /// Sends a batch of datagrams and reports how many were accepted.
  pub(crate) fn udp_send_batch(
    &mut self,
    ep_id: u64,
    pkt_li: &[&[u8]],
    addr_li: &[SocketAddr],
  ) -> IoResult<usize> {
    let cnt = batch_send_cnt(pkt_li.len(), addr_li.len(), usize::MAX)?;
    // An empty batch never touches the socket, so it must not bind it either.
    if cnt == 0 {
      return Ok(0);
    }
    let src = self.udp_src_addr(ep_id)?;
    let ecn = match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => udp.tos_ecn,
      _ => 0,
    };
    if addr_li.len() == 1 {
      let addr = addr_li[0];
      for pkt in &pkt_li[..cnt] {
        self.deliver(src, addr, pkt, 0, ecn)?;
      }
    } else {
      for (pkt, &addr) in pkt_li.iter().zip(addr_li).take(cnt) {
        self.deliver(src, addr, pkt, 0, ecn)?;
      }
    }
    Ok(cnt)
  }

  /// Sends `data` split into consecutive segments of `seg_size` bytes.
  pub(crate) fn udp_send_gso(
    &mut self,
    ep_id: u64,
    data: &[u8],
    addr: SocketAddr,
    seg_size: u16,
  ) -> IoResult<usize> {
    let src = self.udp_src_addr(ep_id)?;
    let ecn = match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      Some(EpKind::Udp(udp)) => udp.tos_ecn,
      _ => 0,
    };
    if seg_size == 0 {
      self.deliver(src, addr, data, 0, ecn)?;
      return Ok(data.len());
    }
    let mut total = 0;
    for seg in data.chunks(usize::from(seg_size)) {
      self.deliver(src, addr, seg, seg_size, ecn)?;
      total += seg.len();
    }
    Ok(total)
  }

  /// Receives one datagram into `dst` and reports its kernel metadata.
  pub(crate) fn udp_recv(&mut self, ep_id: u64, dst: &mut [u8]) -> IoResult<UdpPktMeta> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    let Some(dgram) = udp.rx_queue.pop_front() else {
      return Err(err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK));
    };
    let n = dst.len().min(dgram.data.len());
    dst[..n].copy_from_slice(&dgram.data[..n]);
    Ok(UdpPktMeta {
      addr: dgram.src,
      len: n,
      gso_seg: dgram.gso_seg,
      ecn: dgram.ecn,
      truncated: dgram.data.len() > n,
    })
  }

  /// Receives one datagram from the peer of a connected endpoint.
  ///
  /// Datagrams queued before `connect` are still returned while later
  /// non-peer datagrams are dropped by `find_udp`, and a connected receive
  /// always reports the fixed peer as the source.
  pub(crate) fn udp_recv_connected(&mut self, ep_id: u64, dst: &mut [u8]) -> IoResult<UdpPktMeta> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    let peer = udp
      .peer_addr
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_PIPE))?;
    let dgram = udp
      .rx_queue
      .pop_front()
      .ok_or_else(|| err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK))?;
    let n = dst.len().min(dgram.data.len());
    dst[..n].copy_from_slice(&dgram.data[..n]);
    Ok(UdpPktMeta {
      addr: peer,
      len: n,
      gso_seg: dgram.gso_seg,
      ecn: dgram.ecn,
      truncated: dgram.data.len() > n,
    })
  }

  /// Receives one datagram scattered across `dst_li` and reports its metadata.
  pub(crate) fn udp_recv_vec(
    &mut self,
    ep_id: u64,
    dst_li: &mut [&mut [u8]],
  ) -> IoResult<UdpPktMeta> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    let Some(dgram) = udp.rx_queue.pop_front() else {
      return Err(err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK));
    };
    let mut off = 0usize;
    for dst in dst_li {
      if off >= dgram.data.len() {
        break;
      }
      let take = dst.len().min(dgram.data.len() - off);
      dst[..take].copy_from_slice(&dgram.data[off..off + take]);
      off += take;
    }
    Ok(UdpPktMeta {
      addr: dgram.src,
      len: off,
      gso_seg: dgram.gso_seg,
      ecn: dgram.ecn,
      truncated: dgram.data.len() > off,
    })
  }

  /// Receives a batch of datagrams with their metadata.
  pub(crate) fn udp_recv_batch(
    &mut self,
    ep_id: u64,
    dst_li: &mut [&mut [u8]],
  ) -> IoResult<Vec<UdpPktMeta>> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Udp(udp) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    if udp.rx_queue.is_empty() {
      return Err(err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK));
    }
    let mut meta_li = Vec::with_capacity(dst_li.len().min(udp.rx_queue.len()));
    for dst in dst_li {
      let Some(dgram) = udp.rx_queue.pop_front() else {
        break;
      };
      let n = dst.len().min(dgram.data.len());
      dst[..n].copy_from_slice(&dgram.data[..n]);
      meta_li.push(UdpPktMeta {
        addr: dgram.src,
        len: n,
        gso_seg: dgram.gso_seg,
        ecn: dgram.ecn,
        truncated: dgram.data.len() > n,
      });
    }
    Ok(meta_li)
  }
}
