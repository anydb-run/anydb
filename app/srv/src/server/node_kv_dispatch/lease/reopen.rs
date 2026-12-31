//! Non-blocking fenced reopen for a shard whose engine can no longer clear its commit floor.

use anydb_spi_cluster::LeaseSpi;
use anydb_spi_type::ShardId;
use hio_chan::mpmc;

use super::{AcqEpochRes, LeaseLoopState};
use crate::server::node_kv_dispatch::{COLD_REPLY_POOL_CAP, pooled_raw_reply_channel_with_cap};

impl<L: LeaseSpi + Clone + 'static> LeaseLoopState<L> {
  /// Starts a fenced reopen when the held engine lost the retry segment of an
  /// unresolved commit: the grant is revoked, then re-acquired at `epoch + 1`.
  pub(super) async fn request_fenced_reopen(&mut self, shard: u64) {
    if self.inflight_drain.contains_key(&shard) || self.pending_reopen.contains(&shard) {
      return;
    }
    let sid = ShardId::new(shard);
    // Only an unresolved commit without an exact retry segment justifies a fence bump.
    if !self.mgr.shard_needs_fenced_reopen(sid) {
      return;
    }
    let Some(&grant) = self.active_grant_li.get(&shard).filter(|g| g.epoch.0 != 0) else {
      return;
    };
    self.pending_reopen.insert(shard);
    // The revoke answers no caller; completion is observed through `LoopDoneMsg::Drain`.
    let (reply, _noop_rx) = mpmc::one_async();
    self
      .start_drain(shard, self.spi_node.0, grant.epoch.0, None, reply)
      .await;
    if !self.inflight_drain.contains_key(&shard) {
      self.pending_reopen.remove(&shard);
    }
  }

  /// Re-acquires a fenced shard so a fresh engine replays WAL and Manifest at `epoch + 1`.
  pub(super) async fn start_reopen_acquire(&mut self, shard: u64) {
    let (reply, _noop_rx) = pooled_raw_reply_channel_with_cap::<AcqEpochRes>(COLD_REPLY_POOL_CAP);
    self.start_acquire(shard, reply, false).await;
  }
}
