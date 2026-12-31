//! Stream endpoints: byte pipes, listeners, UDS and handle passing.

use std::{io, net::SocketAddr, path::Path};

use hio_trait::{IoResult, PathView, Shutdown};

use super::*;
use crate::error::err;

impl MockNet {
  /// Binds a stream endpoint to `addr`.
  pub(crate) fn bind_tcp(&mut self, ep_id: u64, addr: SocketAddr) -> IoResult<()> {
    let domain = {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Stream(_) = ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      if ep.domain != Domain::from_addr(addr) {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      }
      if ep.local_addr.is_some() || (addr.port() != 0 && self.addr_taken(addr, ep.cfg)) {
        return Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE));
      }
      ep.domain
    };
    let bound = if addr.port() == 0 {
      self.next_tcp_addr(domain)?
    } else {
      addr
    };
    self.bind_stream_local(ep_id, bound);
    Ok(())
  }

  /// Starts listening on a bound stream endpoint.
  pub(crate) fn listen(&mut self, ep_id: u64, _backlog: i32) -> IoResult<()> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Stream(end) = &mut ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    if ep.local_addr.is_none() {
      return Err(err(io::ErrorKind::NotConnected, TXT_NOT_BOUND));
    }
    end.listener = true;
    Ok(())
  }

  /// Local address of a bound endpoint.
  pub(crate) fn local_addr(&self, ep_id: u64) -> IoResult<SocketAddr> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    ep.local_addr
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NOT_BOUND))
  }

  /// Peer address of a connected endpoint.
  pub(crate) fn peer_addr(&self, ep_id: u64) -> IoResult<SocketAddr> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    ep.peer_addr
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_PIPE))
  }

  /// Records the Nagle setting of an endpoint.
  pub(crate) fn set_nodelay(&mut self, ep_id: u64, nodelay: bool) -> IoResult<()> {
    let ep = self
      .ep_map
      .get_mut(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    ep.cfg.nodelay = nodelay;
    Ok(())
  }

  /// Connects `ep_id` to the listener bound at `addr`.
  pub(crate) fn connect_tcp(&mut self, ep_id: u64, addr: SocketAddr) -> IoResult<()> {
    let (domain, bound) = {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Stream(_) = ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      (ep.domain, ep.local_addr)
    };
    if bound.is_none() {
      let local = self.next_tcp_addr(domain)?;
      self.bind_stream_local(ep_id, local);
    }
    let listener = self
      .find_listener(addr)
      .ok_or_else(|| err(io::ErrorKind::ConnectionRefused, TXT_REFUSED))?;
    let (listen_addr, cfg) = {
      let ep = self
        .ep_map
        .get(&listener)
        .ok_or_else(|| err(io::ErrorKind::ConnectionRefused, TXT_REFUSED))?;
      (
        ep.local_addr
          .ok_or_else(|| err(io::ErrorKind::ConnectionRefused, TXT_REFUSED))?,
        ep.cfg,
      )
    };
    // A wildcard listener exposes the address the client dialed as the local
    // address of the accepted connection.
    let server_addr = if listen_addr.ip().is_unspecified() {
      accepted_local(domain, addr)
    } else {
      listen_addr
    };
    let server = self.open_ep(domain, SockType::Stream, cfg);
    self.bind_stream_local(server, server_addr);
    self.link_pair(ep_id, server);
    if let Some(ep) = self.ep_map.get_mut(&listener)
      && let EpKind::Stream(end) = &mut ep.kind
    {
      end.accept_sq.push_back(server);
    }
    Ok(())
  }

  /// Whether an accept attempt can make progress or must report its outcome.
  ///
  /// A missing endpoint, a non-stream endpoint and a stream socket that never
  /// started listening all report ready, so the accept path surfaces its own
  /// error instead of parking the operation forever.
  pub(crate) fn accept_ready(&self, ep_id: u64) -> bool {
    let Some(ep) = self.ep_map.get(&ep_id) else {
      return true;
    };
    let EpKind::Stream(end) = &ep.kind else {
      return true;
    };
    !end.listener || end.accept_sq.iter().any(|id| self.ep_map.contains_key(id))
  }

  /// Accepts one queued connection.
  pub(crate) fn accept(&mut self, ep_id: u64) -> IoResult<(u64, SocketAddr)> {
    let listener = {
      let ep = self
        .ep_map
        .get(&ep_id)
        .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
      let EpKind::Stream(end) = &ep.kind else {
        return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
      };
      end.listener
    };
    if !listener {
      return Err(err(io::ErrorKind::InvalidInput, TXT_NOT_LISTENER));
    }
    loop {
      let front = match self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
        Some(EpKind::Stream(end)) => end.accept_sq.front().copied(),
        _ => None,
      };
      let Some(server) = front else {
        return Err(err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK));
      };
      if let Some(ep) = self.ep_map.get_mut(&ep_id)
        && let EpKind::Stream(end) = &mut ep.kind
      {
        end.accept_sq.pop_front();
      }
      if let Some(server_ep) = self.ep_map.get(&server)
        && let Some(peer_addr) = server_ep.peer_addr
      {
        return Ok((server, peer_addr));
      }
    }
  }

  /// Resolves the pipe and side of a connected stream endpoint.
  fn stream_end(&self, ep_id: u64) -> IoResult<(usize, usize)> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    let EpKind::Stream(end) = &ep.kind else {
      return Err(err(io::ErrorKind::InvalidInput, TXT_WRONG_TYPE));
    };
    let pid = end
      .pipe
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_PIPE))?;
    Ok((pid, usize::from(end.side)))
  }

  /// Readiness and hang-up state of a parked stream endpoint.
  ///
  /// Returns `None` when the endpoint is gone or not a connected stream. The
  /// hang-up flag covers a closed peer and a peer that shut its write direction,
  /// matching what a kernel readiness report exposes.
  pub(crate) fn idle_state(&self, ep_id: u64) -> Option<(bool, bool)> {
    let ep = self.ep_map.get(&ep_id)?;
    #[cfg(feature = "idle")]
    if let EpKind::Poll { seen_gen } = &ep.kind {
      return Some((*seen_gen != self.read_gen, false));
    }
    let EpKind::Stream(end) = &ep.kind else {
      return None;
    };
    let pid = end.pipe?;
    let side = usize::from(end.side);
    let pipe = &self.pipe_li[pid];
    if !pipe.read_open[side] {
      return Some((true, true));
    }
    let peer_side = 1 - side;
    let hup = !pipe.live[peer_side] || !pipe.write_open[peer_side];
    let ready = hup || !pipe.ring[peer_side].is_empty() || !pipe.pass_queue[peer_side].is_empty();
    Some((ready, hup))
  }

  /// Whether a stream read can make progress without waiting.
  pub(crate) fn read_ready(&self, ep_id: u64) -> bool {
    #[cfg(feature = "idle")]
    if let Some(EpKind::Poll { seen_gen }) = self.ep_map.get(&ep_id).map(|ep| &ep.kind) {
      return *seen_gen != self.read_gen;
    }
    let Ok((pid, side)) = self.stream_end(ep_id) else {
      return true;
    };
    let pipe = &self.pipe_li[pid];
    !pipe.read_open[side]
      || !pipe.live[1 - side]
      || !pipe.write_open[1 - side]
      || !pipe.ring[1 - side].is_empty()
  }

  /// Checks that a write would not fail before queueing it.
  fn write_check(&self, ep_id: u64) -> IoResult<()> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &self.pipe_li[pid];
    if !pipe.write_open[side] {
      return Err(err(io::ErrorKind::BrokenPipe, TXT_WRITE_CLOSED));
    }
    if !pipe.live[1 - side] || !pipe.read_open[1 - side] {
      return Err(err(io::ErrorKind::BrokenPipe, TXT_BROKEN_PIPE));
    }
    Ok(())
  }

  /// Reads up to `dst.len()` queued bytes, returning zero on a finished stream.
  pub(crate) fn read_stream(&mut self, ep_id: u64, dst: &mut [u8]) -> IoResult<usize> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &mut self.pipe_li[pid];
    if !pipe.read_open[side] {
      return Ok(0);
    }
    let ring = &mut pipe.ring[1 - side];
    Ok(ring.read_into(dst))
  }

  /// Reads into a scatter/gather vector, returning the total byte count.
  pub(crate) fn read_stream_vec(
    &mut self,
    ep_id: u64,
    dst_li: &mut [&mut [u8]],
    want: usize,
  ) -> IoResult<usize> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &mut self.pipe_li[pid];
    if !pipe.read_open[side] {
      return Ok(0);
    }
    let mut done = 0;
    for dst in dst_li {
      if done >= want {
        break;
      }
      let room = (want - done).min(dst.len());
      if room == 0 {
        continue;
      }
      let ring = &mut pipe.ring[1 - side];
      let n = ring.read_into(&mut dst[..room]);
      done += n;
      if n < room {
        break;
      }
    }
    Ok(done)
  }

  /// Queues a prefix of `data` for the peer of a stream endpoint.
  ///
  /// The pipe is a plain byte ring with a configurable high-water mark. A write
  /// takes the room left in the ring and returns its length, so an oversized
  /// send makes progress exactly like a real socket short write. Only a full
  /// pipe reports `WouldBlock`, which is the mock's backpressure retry point.
  pub(crate) fn write_stream(&mut self, ep_id: u64, data: &[u8]) -> IoResult<usize> {
    self.write_check(ep_id)?;
    // A zero-byte write always finishes; it must not park on a full pipe.
    if data.is_empty() {
      return Ok(0);
    }
    let (pid, side) = self.stream_end(ep_id)?;
    let ring = &mut self.pipe_li[pid].ring[side];
    let room = self.pipe_cap.saturating_sub(ring.len());
    if room == 0 {
      return Err(err(io::ErrorKind::WouldBlock, TXT_PIPE_FULL));
    }
    let n = data.len().min(room);
    ring.write(&data[..n]);
    Ok(n)
  }

  /// Queues a scatter/gather vector up to `want` bytes, under the pipe cap.
  ///
  /// Like [`Self::write_stream`], it stops at the room left in the ring and
  /// returns the bytes actually queued.
  pub(crate) fn write_stream_vec(
    &mut self,
    ep_id: u64,
    src_li: &[&[u8]],
    want: usize,
  ) -> IoResult<usize> {
    self.write_check(ep_id)?;
    let (pid, side) = self.stream_end(ep_id)?;
    // The queued total is the requested `want` clamped to the vector length,
    // so the cap applies to the bytes that would actually enter the ring.
    let mut total = 0;
    for src in src_li {
      if total >= want {
        break;
      }
      total += (want - total).min(src.len());
    }
    let ring = &mut self.pipe_li[pid].ring[side];
    // An empty vector always finishes, even when the peer ring is full.
    if total == 0 {
      return Ok(0);
    }
    let room = self.pipe_cap.saturating_sub(ring.len());
    if room == 0 {
      return Err(err(io::ErrorKind::WouldBlock, TXT_PIPE_FULL));
    }
    let limit = total.min(room);
    let mut done = 0;
    for src in src_li {
      if done >= limit {
        break;
      }
      let take = (limit - done).min(src.len());
      ring.write(&src[..take]);
      done += take;
    }
    Ok(done)
  }

  /// Applies one half-close to a stream endpoint and returns unconsumed passed handles reclaimed.
  pub(crate) fn shutdown(&mut self, ep_id: u64, how: Shutdown) -> IoResult<usize> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &mut self.pipe_li[pid];
    let mut reclaimed = 0usize;
    if matches!(how, Shutdown::Read | Shutdown::Both) {
      pipe.read_open[side] = false;
      pipe.ring[1 - side].clear();
      for pkt in pipe.pass_queue[1 - side].drain(..) {
        reclaimed += pkt.handle_li.len();
      }
    }
    if matches!(how, Shutdown::Write | Shutdown::Both) {
      pipe.write_open[side] = false;
    }
    Ok(reclaimed)
  }

  /// Creates two connected loopback stream endpoints.
  ///
  /// Both addresses are reserved before any endpoint exists, so a full
  /// ephemeral range fails without leaving an open endpoint behind.
  pub(crate) fn tcp_pair(&mut self) -> IoResult<(u64, u64)> {
    let first_addr = self.next_tcp_addr(Domain::V4)?;
    let second_addr = self.next_tcp_addr(Domain::V4)?;
    let first = self.open_ep(Domain::V4, SockType::Stream, SockCfg::new());
    let second = self.open_ep(Domain::V4, SockType::Stream, SockCfg::new());
    self.bind_stream_local(first, first_addr);
    self.bind_stream_local(second, second_addr);
    self.link_pair(first, second);
    Ok((first, second))
  }

  /// Creates two connected UDS stream endpoints.
  pub(crate) fn uds_pair(&mut self) -> (u64, u64) {
    let first = self.open_ep(Domain::V4, SockType::Stream, SockCfg::new());
    let second = self.open_ep(Domain::V4, SockType::Stream, SockCfg::new());
    self.bind_uds_local(first);
    self.bind_uds_local(second);
    self.link_pair(first, second);
    (first, second)
  }

  /// Creates a listening UDS endpoint at `path`.
  pub(crate) fn uds_bind(&mut self, path: PathView<'_>) -> IoResult<u64> {
    let key = path.to_path_buf();
    if self.uds_map.contains_key(&key) {
      return Err(err(io::ErrorKind::AddrInUse, TXT_ADDR_IN_USE));
    }
    let ep_id = self.open_ep(Domain::V4, SockType::Stream, SockCfg::new());
    self.bind_uds_local(ep_id);
    if let Some(ep) = self.ep_map.get_mut(&ep_id)
      && let EpKind::Stream(end) = &mut ep.kind
    {
      end.uds_path = Some(key.clone());
    }
    self.uds_map.insert(key, ep_id);
    Ok(ep_id)
  }

  /// Connects `ep_id` to the UDS listener bound at `path`.
  ///
  /// The target must already be listening: a bound but unlistened endpoint
  /// refuses the connection, like a real socket, and the client is not bound
  /// before that check so a refusal leaves no endpoint behind.
  pub(crate) fn connect_uds(&mut self, ep_id: u64, path: &Path) -> IoResult<()> {
    let Some(listener) = self.uds_map.get(path).copied() else {
      return Err(err(io::ErrorKind::ConnectionRefused, TXT_REFUSED));
    };
    let Some(ep) = self.ep_map.get(&listener) else {
      return Err(err(io::ErrorKind::ConnectionRefused, TXT_REFUSED));
    };
    let EpKind::Stream(end) = &ep.kind else {
      return Err(err(io::ErrorKind::ConnectionRefused, TXT_REFUSED));
    };
    if !end.listener {
      return Err(err(io::ErrorKind::ConnectionRefused, TXT_REFUSED));
    }
    let cfg = ep.cfg;
    self.bind_uds_local(ep_id);
    let server = self.open_ep(Domain::V4, SockType::Stream, cfg);
    self.bind_uds_local(server);
    self.link_pair(ep_id, server);
    if let Some(ep) = self.ep_map.get_mut(&listener)
      && let EpKind::Stream(end) = &mut ep.kind
    {
      end.accept_sq.push_back(server);
    }
    Ok(())
  }

  /// Returns readable queued bytes without advancing the receive cursor.
  pub(crate) fn fionread(&self, ep_id: u64) -> IoResult<usize> {
    let ep = self
      .ep_map
      .get(&ep_id)
      .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_EP))?;
    match &ep.kind {
      EpKind::Stream(end) => {
        let pid = end
          .pipe
          .ok_or_else(|| err(io::ErrorKind::NotConnected, TXT_NO_PIPE))?;
        let side = usize::from(end.side);
        Ok(self.pipe_li[pid].ring[1 - side].len())
      }
      EpKind::Udp(udp) => Ok(udp.rx_queue.front().map_or(0, |d| d.data.len())),
      #[cfg(feature = "idle")]
      EpKind::Poll { .. } => Ok(0),
    }
  }

  /// Peeks incoming bytes into `dst` without removing them from the stream ring.
  pub(crate) fn peek_stream(&self, ep_id: u64, dst: &mut [u8]) -> IoResult<usize> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &self.pipe_li[pid];
    if !pipe.read_open[side] {
      return Ok(0);
    }
    let ring = &pipe.ring[1 - side];
    Ok(ring.peek_into(dst))
  }

  /// Whether a pass-handle UDS receive can make progress without waiting.
  pub(crate) fn pass_ready(&self, ep_id: u64) -> bool {
    let Ok((pid, side)) = self.stream_end(ep_id) else {
      return true;
    };
    let pipe = &self.pipe_li[pid];
    !pipe.read_open[side]
      || !pipe.live[1 - side]
      || !pipe.write_open[1 - side]
      || !pipe.pass_queue[1 - side].is_empty()
  }

  /// Sends one payload and attached handle slice over a connected stream pipe.
  pub(crate) fn pass_send(
    &mut self,
    ep_id: u64,
    data: &[u8],
    handle_li: &[u64],
  ) -> IoResult<usize> {
    self.write_check(ep_id)?;
    let (pid, side) = self.stream_end(ep_id)?;
    self.pipe_li[pid].pass_queue[side].push_back(MockPassPacket {
      payload: data.to_vec(),
      handle_li: handle_li.to_vec(),
    });
    Ok(data.len())
  }

  /// Pops one passed message packet from the peer UDS endpoint.
  pub(crate) fn pass_pop(&mut self, ep_id: u64) -> IoResult<Option<MockPassPacket>> {
    let (pid, side) = self.stream_end(ep_id)?;
    let pipe = &mut self.pipe_li[pid];
    if !pipe.read_open[side] {
      return Ok(None);
    }
    if let Some(pkt) = pipe.pass_queue[1 - side].pop_front() {
      return Ok(Some(pkt));
    }
    if !pipe.live[1 - side] || !pipe.write_open[1 - side] {
      return Ok(None);
    }
    Err(err(io::ErrorKind::WouldBlock, TXT_WOULD_BLOCK))
  }
}
