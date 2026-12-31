//! Bounded accept handoff for cores sharing one listener queue.
//!
//! On kernels where several cores may accept from the same queue, a worker that
//! wins more connections than its peers should hand the surplus unbound sockets
//! to the next core instead of adopting them all locally. Each core owns one
//! capacity-one inbox, so a slow peer holds at most one queued socket and can
//! never stop the other cores from serving the shared listener.

use core::net::SocketAddr;
use std::net::TcpListener as StdTcpListener;

use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, select};
use hio_net::{Unbound, retry_accept_attempt};
use hio_trait::{IoResult, TcpDriver};

use crate::{TcpListener, TcpStream};

/// Accepted socket still waiting for the receiving core to adopt it.
type Socket<D> = (Unbound<D>, SocketAddr);
/// Capacity-one handoff channel of one receiving core.
type Inbox<D> = mpmc::One<Option<Socket<D>>>;

/// Local TCP listener paired with the route that serves it across cores.
pub type SharedListener<D> = (StdTcpListener, AcceptRoute<D>);

/// Round-robin handoff router of one core's share of a shared listener.
pub struct AcceptRoute<D: TcpDriver> {
  /// Index of the core that owns this route.
  local: usize,
  /// Core that receives the next accepted socket.
  next: usize,
  /// Handoffs addressed to this core.
  inbox: MAsyncRx<Inbox<D>>,
  /// One capacity-one sender per core, including this core.
  peers: Box<[MAsyncTx<Inbox<D>>]>,
  /// Consecutive transient local accept failures of this core's route.
  backoff_attempt: u32,
}

impl<D: TcpDriver> AcceptRoute<D> {
  /// Builds one route per core over `count` paired capacity-one inboxes.
  ///
  /// Every route keeps its own accept backoff sequence, so consecutive
  /// transient failures of one core keep growing across accept rounds while a
  /// local success resets it.
  pub fn plan(count: usize) -> impl Iterator<Item = Self> {
    let (tx, rx): (Vec<_>, Vec<_>) = (0..count)
      .map(|_| mpmc::one_async::<Option<Socket<D>>>())
      .unzip();
    let peers = tx.into_boxed_slice();
    rx.into_iter().enumerate().map(move |(local, inbox)| Self {
      local,
      next: local,
      inbox,
      peers: peers.clone(),
      backoff_attempt: 0,
    })
  }

  /// Waits for one connection and adopts it on the listener's core.
  ///
  /// While `draining`, only handoffs already queued for this core are returned;
  /// sealing the empty inbox lets the loop stop after the last queued socket.
  pub async fn accept(
    &mut self,
    listener: &TcpListener<D>,
    draining: bool,
  ) -> IoResult<Option<(TcpStream<D>, SocketAddr)>> {
    let pair = if draining {
      // Seal an empty slot atomically. A sender winning the race owns the slot
      // until we take its already accepted socket. Retry sealing on the next call.
      if self.seal() {
        return Ok(None);
      }
      let pair = self.inbox.recv().await.ok().flatten();
      if pair.is_some() {
        // Taking the socket emptied the slot; seal it again at once so a peer
        // that accepted concurrently falls back to local adoption instead of
        // queueing another connection for this stopped core.
        let _ = self.seal();
      }
      pair
    } else {
      self.next_socket(listener).await?
    };
    let Some((socket, peer)) = pair else {
      return Ok(None);
    };
    Ok(Some((
      TcpStream::from_unbound(listener.net_core().clone(), socket)?,
      peer,
    )))
  }

  /// Seals this core's inbox when it is empty.
  ///
  /// The seal marker tells a peer that wins a later race that this core has
  /// stopped accepting handoffs, so the peer must adopt the socket locally.
  /// Returns `true` when the marker was placed; a full or closed slot returns
  /// `false` and remains for its owner to drain or drop.
  pub fn seal(&self) -> bool {
    self.peers[self.local].try_send(None).is_ok()
  }

  /// Accepts locally or receives a handoff, then balances surplus connections.
  ///
  /// Only a successful local accept resets the route's backoff sequence: a
  /// received handoff leaves it untouched, so a peer that keeps feeding this
  /// core during a resource shortage does not mask its own failures.
  async fn next_socket(&mut self, listener: &TcpListener<D>) -> IoResult<Option<Socket<D>>> {
    loop {
      // Always take a queued socket first. A received handoff is never forwarded again.
      let accepted = match select(self.inbox.recv(), listener.accept_unbound()).await {
        Either::Left(Ok(socket)) => return Ok(socket),
        Either::Left(Err(_)) => {
          return accept_unbound_retry(listener, &mut self.backoff_attempt)
            .await
            .map(Some);
        }
        Either::Right(Ok(accepted)) => {
          self.backoff_attempt = 0;
          accepted
        }
        Either::Right(Err(err)) => {
          // Keep draining peer handoffs while transient accept errors back off.
          match select(
            self.inbox.recv(),
            retry_accept_attempt(err, &mut self.backoff_attempt),
          )
          .await
          {
            Either::Left(Ok(socket)) => return Ok(socket),
            Either::Left(Err(_)) => {
              return accept_unbound_retry(listener, &mut self.backoff_attempt)
                .await
                .map(Some);
            }
            Either::Right(res) => res?,
          }
          continue;
        }
      };
      let target = self.next;
      self.next = (target + 1) % self.peers.len();
      if target == self.local {
        return Ok(Some(accepted));
      }
      if let Err(err) = self.peers[target].try_send(Some(accepted)) {
        // A busy or stopped target must not cost the client its connection.
        return Ok(err.into_inner());
      }
    }
  }
}

/// Re-accepts after a transient failure until one connection is available.
async fn accept_unbound_retry<D: TcpDriver>(
  listener: &TcpListener<D>,
  attempt: &mut u32,
) -> IoResult<Socket<D>> {
  loop {
    match listener.accept_unbound().await {
      Ok(accepted) => {
        *attempt = 0;
        return Ok(accepted);
      }
      Err(err) => retry_accept_attempt(err, attempt).await?,
    }
  }
}
