//! Per-tenant inbound upstream link plane and its replica applier adapter.
//!
//! [`ReplPlane`] keeps one configured upstream per tenant together with the
//! durable checkpoint of its last link, and [`UpstreamApply`] mirrors the live
//! handshake state into the shared cells [`ROLE` and `INFO`] read.

use core::cell::Cell;
use std::{collections::BTreeMap, rc::Rc, time::Duration};

use anydb_base::TenantId;
use anydb_kv::KvClient;
use anydb_valkey_repl::{
  REPL_ID_LEN, ReplPos, ReplicaAction, ReplicaApply, ReplicaState, Result as ReplResult,
  ValkeyStoreApply, is_repl_id,
};
use hio::sync::AbortSource;

/// Identifier reported before the primary hands out a real one.
pub(crate) const ZERO_REPL_ID: &str = "0000000000000000000000000000000000000000";

/// Message returned when the upstream socket cannot be opened.
pub(crate) const REPLICA_DIAL_ERR: &[u8] = b"replica link could not be established";

/// Message returned for a malformed replication command.
pub(crate) const REPL_PROTOCOL_ERR: &[u8] = b"invalid replication command";
/// Upper bound of one synchronous upstream dial.
pub(crate) const REPLICA_DIAL_WAIT: Duration = Duration::from_secs(5);
/// Upper bound of one full-resync watermark wait.
///
/// A real cluster feed parks until a change arrives, so a quiet database would
/// never report a newer resolved timestamp. The wait is therefore bounded and
/// merely closes the usual CDC latency window; a full resync never blocks.
pub(crate) const RESOLVE_WAIT: Duration = Duration::from_secs(1);

/// One configured upstream link of a single tenant.
#[derive(Debug)]
pub(crate) struct Upstream {
  /// Upstream host name or numeric address.
  pub(crate) host: String,
  /// Upstream client port.
  pub(crate) port: u16,
  /// Live lifecycle state reported by `ROLE` and `INFO`.
  pub(crate) state: Rc<Cell<ReplicaState>>,
  /// Next byte expected from the primary.
  pub(crate) offset: Rc<Cell<u64>>,
  /// Current replication identifier.
  pub(crate) repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
  /// Cancellation handle of the link task.
  pub(crate) abort: Rc<AbortSource>,
}

impl Upstream {
  /// Host the link dials.
  #[inline]
  pub(crate) fn host(&self) -> &str {
    &self.host
  }

  /// Port the link dials.
  #[inline]
  pub(crate) const fn port(&self) -> u16 {
    self.port
  }

  /// Live lifecycle state.
  #[inline]
  pub(crate) fn state(&self) -> ReplicaState {
    self.state.get()
  }

  /// Next byte expected from the primary.
  #[inline]
  pub(crate) fn offset(&self) -> u64 {
    self.offset.get()
  }

  /// Current replication identifier.
  #[inline]
  pub(crate) fn repl_id(&self) -> [u8; REPL_ID_LEN] {
    self.repl_id.get()
  }

  /// Whether the incremental stream is attached.
  #[inline]
  pub(crate) fn is_linked(&self) -> bool {
    matches!(self.state.get(), ReplicaState::Stream)
  }
}

/// Per-tenant replication plane of one server core.
#[derive(Debug, Default)]
pub(crate) struct ReplPlane {
  upstream_map: BTreeMap<TenantId, Upstream>,
  /// Durable checkpoint of the last link of each tenant.
  ///
  /// `REPLICAOF NO ONE` stops the running task but keeps this position, so a
  /// later link to the same primary can request a partial resynchronization.
  pub(crate) checkpoint_map: BTreeMap<TenantId, ReplPos>,
}

impl ReplPlane {
  /// Builds an empty plane.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      upstream_map: BTreeMap::new(),
      checkpoint_map: BTreeMap::new(),
    }
  }

  /// Installs one already-started upstream for a tenant.
  pub(crate) fn set(&mut self, tenant_id: TenantId, upstream: Upstream) {
    self.upstream_map.insert(tenant_id, upstream);
  }

  /// Stops the upstream of one tenant and keeps its durable checkpoint.
  pub(crate) fn clear(&mut self, tenant_id: TenantId) -> bool {
    let Some(upstream) = self.upstream_map.remove(&tenant_id) else {
      return false;
    };
    upstream.abort.abort();
    let repl_id = upstream.repl_id.get();
    // The all-zero sentinel of a link that never synced is not resumable.
    if is_repl_id(&repl_id) {
      self
        .checkpoint_map
        .insert(tenant_id, ReplPos::new(repl_id, upstream.offset.get()));
    }
    true
  }

  /// Durable checkpoint a new link of one tenant resumes from.
  #[inline]
  pub(crate) fn checkpoint(&self, tenant_id: TenantId) -> Option<ReplPos> {
    self.checkpoint_map.get(&tenant_id).copied()
  }

  /// Upstream configured by one tenant.
  #[inline]
  pub(crate) fn upstream(&self, tenant_id: TenantId) -> Option<&Upstream> {
    self.upstream_map.get(&tenant_id)
  }

  /// Whether one tenant is configured as a replica.
  #[inline]
  pub(crate) fn is_replica(&self, tenant_id: TenantId) -> bool {
    self.upstream_map.contains_key(&tenant_id)
  }
}

/// Replica applier that mirrors the live handshake state into shared cells.
pub(crate) struct UpstreamApply<B: KvClient + 'static> {
  /// Applier that lands every replayed action in the real store.
  pub(crate) inner: ValkeyStoreApply<B>,
  /// Handshake state the shared cells mirror.
  pub(crate) state: Rc<Cell<ReplicaState>>,
  /// Next byte expected from the primary.
  pub(crate) offset: Rc<Cell<u64>>,
  /// Current replication identifier.
  pub(crate) repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
}

impl<B: KvClient + 'static> ReplicaApply for UpstreamApply<B> {
  async fn apply(&mut self, action: ReplicaAction) -> ReplResult<()> {
    match &action {
      ReplicaAction::FullResync(pos) => {
        self.repl_id.set(pos.repl_id);
        self.offset.set(pos.offset);
        self.state.set(ReplicaState::Snapshot);
      }
      ReplicaAction::Continue(repl_id) => {
        if let Some(repl_id) = repl_id {
          self.repl_id.set(*repl_id);
        }
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Snapshot(_) => self.state.set(ReplicaState::Snapshot),
      ReplicaAction::Write(_) | ReplicaAction::Streaming => {
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Send(_) => {}
    }
    ReplicaApply::apply(&mut self.inner, action).await
  }

  fn advance(&mut self, offset: u64) {
    self.offset.set(self.offset.get().max(offset));
    ReplicaApply::advance(&mut self.inner, offset);
  }
}
