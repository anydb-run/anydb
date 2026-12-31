//! Consensus-quorum-backed `anydb_spi_cluster::LeaseSpi` client for [`ShardMgr`].

mod pump;
mod remote;

use core::time::Duration;
use std::rc::Rc;

use anydb_cluster_consensus::{
  DurableLog, SpiConsensusDriver, WitnessNode, lease_sm::ShardAuthView,
};
use anydb_kv_lsm::LsmErr;
use anydb_spi_cache::BlockCache;
use anydb_spi_cluster::{ConsensusDriver, DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::ShardId;
use hio_sync::Notify;
use hio_trait::UdpDriver;

pub use self::remote::{LeaseAuthority, RemoteLeaseClient};
use self::{pump::ConsensusAuthority, remote::LeaseSyncState};
use crate::{error::ShardErr, mgr::ShardMgr};

pub(super) fn map_shard_err(err: ShardErr) -> DriverErr {
  match err {
    ShardErr::ShardNotHeld(id) => DriverErr::NotFound(format!("shard {id} lease not found").into()),
    ShardErr::Draining(_) => DriverErr::Fenced,
    ShardErr::LeaseExpired(_) => DriverErr::LeaseExpired,
    ShardErr::Fenced {
      expected, actual, ..
    }
    | ShardErr::Lsm(LsmErr::Fenced { expected, actual }) => {
      DriverErr::StaleEpoch { expected, actual }
    }
    e @ ShardErr::ReadProtection { .. } => DriverErr::Io(e.to_string().into()),
    e @ ShardErr::SnapshotTooOld { .. } => DriverErr::Internal(e.to_string().into()),
    ShardErr::Lsm(other) => DriverErr::Io(other.to_string().into()),
    ShardErr::InvalidCfg(msg) => DriverErr::Internal(msg),
  }
}

const DEFAULT_QUORUM_TIMEOUT: Duration = Duration::from_millis(1_500);

type ConsensusLeaseClient<O, D, C, W> = RemoteLeaseClient<O, D, C, ConsensusAuthority<O, D, C, W>>;

/// Consensus-quorum-backed `LeaseSpi` client coordinating shard fencing, recovery, and renewal.
pub struct ShardLeaseClient<O, D, C, W> {
  inner: ConsensusLeaseClient<O, D, C, W>,
}

impl<
  O: ObjStore + Clone,
  D,
  C: BlockCache + Clone,
  D2: UdpDriver + 'static,
  L: DurableLog + 'static,
> ShardLeaseClient<O, D, C, SpiConsensusDriver<D2, L>>
{
  /// Builds a quorum-backed `LeaseSpi` client directly from a running [`WitnessNode`],
  /// consuming its single recovery and commit event stream with pure event-driven wakeups.
  pub fn from_witness(mgr: Rc<ShardMgr<O, D, C>>, witness: WitnessNode<D2, L>) -> Self {
    let notify = witness.event_notify();
    Self::new(mgr, SpiConsensusDriver::new(witness)).with_event_notify(notify)
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone, W: ConsensusDriver>
  ShardLeaseClient<O, D, C, W>
{
  /// Builds a quorum-backed `LeaseSpi` client over `mgr` and `consensus`.
  pub fn new(mgr: Rc<ShardMgr<O, D, C>>, consensus: W) -> Self {
    let sync = Rc::new(LeaseSyncState::default());
    let auth = ConsensusAuthority::new(Rc::clone(&mgr), consensus, Rc::clone(&sync), None);
    Self {
      inner: RemoteLeaseClient::with_sync(mgr, auth, sync),
    }
  }

  /// Attaches an event notifier so consensus commit waits wake on events without polling.
  #[must_use]
  pub fn with_event_notify(mut self, notify: Rc<Notify>) -> Self {
    self.inner.auth_mut().set_event_notify(notify);
    self
  }

  /// Overrides the timeout after which an uncommitted proposal returns [`DriverErr::NoQuorum`].
  #[must_use]
  pub fn with_quorum_timeout(mut self, timeout: Duration) -> Self {
    self.inner.auth_mut().quorum_timeout = timeout;
    self
  }

  /// Borrows the underlying [`ShardMgr`].
  pub fn shard_mgr(&self) -> &Rc<ShardMgr<O, D, C>> {
    self.inner.shard_mgr()
  }

  /// Returns how many serviceable lease grants this client has published after recovery.
  pub fn published_serviceable_cnt(&self) -> u64 {
    self.inner.auth().published_serviceable_cnt.get()
  }

  /// Returns the latest locally applied authoritative lease view for `shard`.
  pub fn authoritative_view(&self, shard: ShardId) -> DriverResult<Option<ShardAuthView>> {
    self.inner.auth().authoritative_view(shard)
  }

  /// Runs a quorum read barrier and returns the majority-committed authoritative lease view.
  pub async fn authoritative_sync_view(
    &self,
    shard: ShardId,
  ) -> DriverResult<Option<ShardAuthView>> {
    let view = self.inner.auth().sync_view(shard).await?;
    Ok(
      self
        .inner
        .sync_state()
        .view_for_client(self.inner.shard_mgr().self_node, shard, view),
    )
  }

  /// Compacts the underlying consensus log using the current deterministic lease state snapshot.
  pub async fn compact_log(&self) -> DriverResult<()> {
    self.inner.auth().compact_log().await
  }
}

impl<
  O: ObjStore + ObjStreamStore + Clone + 'static,
  D,
  C: BlockCache + Clone + 'static,
  W: ConsensusDriver,
> LeaseSpi for ShardLeaseClient<O, D, C, W>
{
  async fn acquire(&mut self, shard: ShardId) -> DriverResult<LeaseGrant> {
    let grant = self.inner.acquire(shard).await?;
    let cnt = self.inner.auth().published_serviceable_cnt.get();
    self
      .inner
      .auth()
      .published_serviceable_cnt
      .set(cnt.saturating_add(1));
    Ok(grant)
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.inner.renew(grant).await
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    self.inner.revoke(grant).await
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    self.inner.verify(grant).await
  }
}
