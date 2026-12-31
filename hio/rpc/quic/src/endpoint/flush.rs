//! Datagram send queue flushing (GSO & batching), buffer recycling, and
//! path-MTU / permanent send failure handling.

use std::{collections::VecDeque, net::SocketAddr, time::Instant};

use hio_quic_core::batch::{SendPrefix, try_send_prefix};
pub use hio_quic_core::batch::{
  drop_pending, is_message_too_long, is_transient_send_err, recycle_buf,
};
use hio_trait::UdpDriver;
use hio_udp::{BATCH_CAP, UdpError};

use super::Endpoint;
use crate::error::{Error, Result};

/// Datagrams flushed in one system call.
const FLUSH_CAP: usize = BATCH_CAP;

impl<D: UdpDriver> Endpoint<D> {
  /// Drains the queue, preferring GSO when every datagram in a
  /// same-destination prefix also shares one size.
  ///
  /// Only the accepted prefix leaves the queue, so the remaining datagrams stay
  /// in FIFO order instead of being appended behind newer ones. A send that
  /// cannot proceed leaves the queue untouched and hands the first socket error,
  /// with the size of the rejected datagram, to the caller; `None` reports a
  /// non-blocking socket that would have waited.
  pub(super) fn flush(
    &self,
    pending: &mut VecDeque<(SocketAddr, Vec<u8>)>,
  ) -> Option<(SocketAddr, usize, UdpError)> {
    while !pending.is_empty() {
      let plan = SendPrefix::plan(pending, self.sock.gso_max_seg());
      let addr = plan.addr;
      let mut seg_li: [&[u8]; FLUSH_CAP] = [&[]; FLUSH_CAP];
      for (slot, (_, datagram)) in seg_li.iter_mut().zip(pending.iter().take(plan.addr_cnt)) {
        *slot = datagram.as_slice();
      }
      let sent = match try_send_prefix(&self.sock, &plan, &seg_li) {
        Some(Ok(sent)) if sent.cnt > 0 => sent.cnt,
        Some(Ok(_)) => return None,
        Some(Err(err)) => return Some((addr, pending[0].1.len(), err)),
        None => return None,
      };
      {
        let mut inner = self.inner.borrow_mut();
        for _ in 0..sent {
          let Some((_, buf)) = pending.pop_front() else {
            break;
          };
          recycle_buf(&mut inner.pool, buf);
        }
      }
    }
    None
  }

  /// Converges on errors that retrying the same datagram cannot fix.
  pub(super) fn on_send_failure(
    &self,
    addr: SocketAddr,
    rejected: usize,
    err: UdpError,
    pending: &mut VecDeque<(SocketAddr, Vec<u8>)>,
    now: Instant,
  ) -> Result<()> {
    if is_transient_send_err(&err) {
      return Ok(());
    }
    let mut inner = self.inner.borrow_mut();
    drop_pending(&mut inner.pool, pending, addr);
    if is_message_too_long(&err) {
      if inner.shrink_peer(addr, rejected, now) {
        return Err(Error::Closed);
      }
      return Ok(());
    }
    // A permanent error means the path to this peer is gone. Drain only its
    // connections so one unreachable peer cannot starve the others.
    inner.drain_peer(addr, &err.to_string(), now);
    Ok(())
  }
}
