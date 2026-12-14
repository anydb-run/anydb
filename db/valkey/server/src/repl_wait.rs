//! Event-driven `WAIT` and `WAITAOF` parking on the outbound replication plane.

use std::time::{Duration, Instant};

use anydb_kv::KvClient;
use anydb_valkey_repl::ReplScope;
use hio::{Either, select, time::timeout, r#trait::RemoteWake};
use hio_sync::AbortToken;

use crate::server::ValkeyServer;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Parks until `want` replicas acknowledge `offset`, the caller timeout
  /// expires, or the connection is aborted.
  ///
  /// The wait is event-driven and never polls: a local acknowledgement fires
  /// the stream wake, and a peer-core summary fires the mesh notify. Every
  /// iteration drains the mesh inbox through
  /// [`crate::pubsub_hub::ValkeyServer::pump_mesh`] before it re-reads the
  /// projection, so a summary that arrives while parked counts in this wait
  /// instead of idling until the next command boundary. Before any peer
  /// replica is counted, the local projection must have caught up with the
  /// newest peer watermark, so an acknowledgement can never precede the
  /// commits it is supposed to cover. A zero timeout blocks until an abort.
  pub(crate) async fn await_replica_ack(
    &self,
    scope: ReplScope,
    want: usize,
    timeout_ms: u64,
    offset: u64,
    abort: &AbortToken,
  ) -> usize {
    let deadline = (timeout_ms != 0).then(|| Instant::now() + Duration::from_millis(timeout_ms));
    loop {
      // A summary may sit in the inbox from before the park or from a wake
      // that raced the previous recheck; apply it before the projection reads.
      self.pump_mesh();
      let (acked, wake, local_resolved, peer_ack, peer_resolved) = {
        let plane = self.outbound.borrow();
        (
          plane.count_acked(scope, offset).unwrap_or(0),
          plane.ack_wait(scope),
          plane.resolved_ts(scope).unwrap_or(0),
          self.peer_acked(scope.tenant_id.get(), scope.db_id.get(), offset),
          self.peer_resolved_max(scope.tenant_id.get(), scope.db_id.get()),
        )
      };
      // The projection gate: peer summaries announce commits this core's feed
      // may not have replayed yet, so those replicas only count once the
      // local projection covers the same watermark.
      let total = if local_resolved >= peer_resolved {
        acked.saturating_add(peer_ack)
      } else {
        acked
      };
      if total >= want {
        return total;
      }
      let Some(wake) = wake else {
        return total;
      };
      let notified = wake.notified();
      let mesh = self.mesh_notify.notified();
      match deadline {
        Some(at) => {
          let wait_for = at.saturating_duration_since(Instant::now());
          let wait = select(notified, mesh);
          match select(abort.aborted(), timeout(wait_for, wait)).await {
            Either::Left(()) | Either::Right(Err(_)) => return total,
            Either::Right(Ok(_)) => {}
          }
        }
        None => {
          // No timeout: park until an abort, an acknowledgement or a peer
          // summary wakes the loop. No stand-in timer arms here.
          match select(abort.aborted(), select(notified, mesh)).await {
            Either::Left(()) => return total,
            Either::Right(_) => {}
          }
        }
      }
    }
  }
}
