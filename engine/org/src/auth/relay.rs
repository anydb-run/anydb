//! Optional node-level quota relay attached to one per-core [`OrgPlane`].
//!
//! In a multi-core compute node, every worker core keeps its own local
//! [`OrgPlane`] for lock-free authentication and counter accounting. Attaching
//! a relay routes only durable slice scale-up and release to the node-level
//! coordinator over `hio_chan`, so all cores share one `SYS_CONN_LEASE` row
//! per scope instead of creating one slice per worker core.

use core::{cell::RefCell, future::Future, pin::Pin};
use std::rc::Rc;

use anydb_base::{NodeId, TimeoutBudget};

use super::OrgPlane;
use crate::{
  error::Result,
  lookup::OrgLoader,
  model::ConnLeaseSlice,
  store::{ConnLeaseStore, LeaseReq},
};

/// Boxed future returned by one node-level reservation request.
type ReserveFuture = Pin<Box<dyn Future<Output = Result<Option<ConnLeaseSlice>>>>>;
/// Boxed future returned by one node-level release request.
type ReleaseFuture = Pin<Box<dyn Future<Output = Result<()>>>>;
/// Callback reserving or scaling up credits from the node-level pool.
type ReserveFn = Box<dyn Fn(LeaseReq, TimeoutBudget) -> ReserveFuture>;
/// Callback returning unused credits to the node-level pool.
type ReleaseFn = Box<dyn Fn(ConnLeaseSlice, TimeoutBudget) -> ReleaseFuture>;

/// Per-node quota relay owned by one worker core's plane.
pub(super) struct LeaseRelay {
  reserve: ReserveFn,
  release: ReleaseFn,
}

impl<L: OrgLoader, S: ConnLeaseStore> OrgPlane<L, S> {
  /// Overrides the `NodeId` stamped into durable `SYS_CONN_LEASE` slices.
  ///
  /// Single-event-loop deployments that share one [`OrgPlane`] across all
  /// listeners call this with the compute node's raw identifier so the slice
  /// key matches `SYS_NODE_LEASE` directly.
  #[inline]
  pub fn set_lease_node_id(&self, node_id: NodeId) {
    self.node_id.set(node_id);
  }

  /// Current `NodeId` stamped into durable `SYS_CONN_LEASE` slices.
  #[inline]
  pub fn lease_node_id(&self) -> NodeId {
    self.node_id.get()
  }

  /// Installs a node-level credit relay for slice reservation and release.
  ///
  /// Once installed, this plane never writes per-worker rows directly to the
  /// backing store; it asks the relay for local credit grants and returns
  /// idle credits to the node pool.
  pub fn set_lease_relay<R, D>(&self, reserve: R, release: D)
  where
    R: Fn(LeaseReq, TimeoutBudget) -> ReserveFuture + 'static,
    D: Fn(ConnLeaseSlice, TimeoutBudget) -> ReleaseFuture + 'static,
  {
    *self.relay.borrow_mut() = Some(Rc::new(LeaseRelay {
      reserve: Box::new(reserve),
      release: Box::new(release),
    }));
  }

  /// Reserves or scales up a slice through the relay when installed, otherwise
  /// directly against the backing store.
  pub(super) async fn relay_reserve(
    &self,
    req: LeaseReq,
    budget: TimeoutBudget,
  ) -> Result<Option<ConnLeaseSlice>> {
    let relay = self.relay.borrow().clone();
    match relay {
      Some(relay) => (relay.reserve)(req, budget).await,
      None => self.store.reserve_slice(req, budget).await,
    }
  }

  /// Releases a slice through the relay when installed, otherwise directly
  /// against the backing store.
  pub(super) async fn relay_release(
    &self,
    slice: ConnLeaseSlice,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let relay = self.relay.borrow().clone();
    match relay {
      Some(relay) => (relay.release)(slice, budget).await,
      None => self.store.release_slice(&slice, budget).await,
    }
  }
}

/// Keeps the relay slot type concise inside [`OrgPlane`].
pub(super) type RelaySlot = RefCell<Option<Rc<LeaseRelay>>>;
