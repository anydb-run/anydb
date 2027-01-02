//! Keep early grants live while later shards open, before the regular lease loop is attached.

use core::{future::Future, pin::pin, time::Duration};
use std::collections::{BTreeMap, BTreeSet};

use anydb_net::Shutdown;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_exec::{Either, select, sleep, timeout};

use super::{
  super::node_kv::{AcquireErr, AcquireLeaseOpts, KvNodeMesh, acquire_lease_bounded},
  build_roster_members,
  dispatch::NodeShardMgr,
  install_shard_coverage_roster, shard_owner_core,
};
use crate::error::{Error, Result};

pub(super) fn renew_schedule(ttl: u64) -> (Duration, u64) {
  let step = (ttl / 3).max(20).min((ttl / 2).max(1));
  let safe_ttl = ttl.saturating_sub((ttl / 50).max(1)).max(ttl.min(1));
  (Duration::from_millis(step), safe_ttl.saturating_sub(step))
}

// The replay token in grant.expire_ms may exceed the manager's actual safety deadline.
fn local_expiry(mgr: &NodeShardMgr, grant: LeaseGrant) -> Option<u64> {
  mgr
    .lease(grant.shard)
    .filter(|lease| lease.epoch == grant.epoch)
    .map(|lease| lease.expire_ms)
}

struct Startup<'a, L> {
  mgr: &'a NodeShardMgr,
  mesh: &'a KvNodeMesh,
  lease_client: L,
  grant_li: &'a mut BTreeMap<u64, LeaseGrant>,
  due_li: BTreeSet<(u64, u64)>,
  ideal_remaining_ms: u64,
}

impl<L: LeaseSpi> Startup<'_, L> {
  fn now(&self) -> Result<u64> {
    self
      .mgr
      .try_current_now_ms()
      .map_err(|err| Error::Server(format!("startup lease clock: {err}")))
  }

  fn expiry(&self, grant: LeaseGrant) -> Result<u64> {
    local_expiry(self.mgr, grant)
      .ok_or_else(|| Error::Server(format!("lost startup lease for shard {}", grant.shard.0)))
  }

  fn install(&mut self, grant: LeaseGrant) -> Result<()> {
    let sid = grant.shard.0;
    self.grant_li.insert(sid, grant);
    let due = self.expiry(grant)?.saturating_sub(self.ideal_remaining_ms);
    self.due_li.insert((due, sid));
    Ok(())
  }

  async fn yield_read_guard_loss(&mut self, sid: u64, grant: LeaseGrant, detail: &str) {
    log::warn!(
      "shard {sid} startup lease epoch {} retiring fenced after read guard loss: {detail}",
      grant.epoch
    );
    self.grant_li.remove(&sid);
    self.due_li.retain(|&(_, due_sid)| due_sid != sid);
    self.mgr.remove_held_if_revoked(grant.shard, grant.epoch);
    self.mesh.remove_shard_owner(sid).await;
    self
      .mesh
      .topo
      .remove_shard_grant_at_epoch(grant.shard, grant.owner, grant.epoch)
      .await;
  }

  async fn renew(&mut self, sid: u64) -> Result<()> {
    let grant = self
      .grant_li
      .get(&sid)
      .copied()
      .ok_or_else(|| Error::Server(format!("missing startup lease grant for shard {sid}")))?;
    let expiry = self.expiry(grant)?;
    let remaining = expiry.saturating_sub(self.now()?);
    if remaining == 0 {
      return Err(Error::Server(format!(
        "startup lease expired for shard {sid}"
      )));
    }
    match timeout(
      Duration::from_millis(remaining),
      self.lease_client.renew(grant),
    )
    .await
    {
      Ok(Ok(next)) => self.install(next),
      Ok(Err(
        err @ (DriverErr::NoQuorum
        | DriverErr::NotLeader { .. }
        | DriverErr::Partitioned(_)
        | DriverErr::NotRoutable(_)
        | DriverErr::Io(_)),
      )) => {
        // Keep the original token so an uncertain renewal is reconciled on retry.
        let now = self.now()?;
        let retry = (expiry.saturating_sub(now) / 2).clamp(1, 250);
        self
          .due_li
          .insert((now.saturating_add(retry).min(expiry), sid));
        log::debug!("transient startup lease renewal error for shard {sid}: {err}");
        Ok(())
      }
      Ok(Err(err)) => {
        if matches!(err, DriverErr::Fenced)
          && let Some(detail) = self.mgr.unconfirmed_read_guard(grant.shard, grant.epoch)
        {
          self.yield_read_guard_loss(sid, grant, &detail).await;
          return Ok(());
        }
        Err(Error::Server(format!(
          "startup lease renewal failed for shard {sid}: {err}"
        )))
      }
      Err(_) => Err(Error::Server(format!(
        "startup lease renewal timed out for shard {sid}"
      ))),
    }
  }

  async fn drive<F: Future>(&mut self, operation: F) -> Result<F::Output> {
    let mut operation = pin!(operation);
    let mut first = true;
    while let Some(&(due, sid)) = self.due_li.first() {
      let delay = due.saturating_sub(self.now()?);
      // Service one overdue grant first. After each renewal always poll the same
      // operation before starting another renewal, even if more grants are due.
      if (!first || delay > 0)
        && let Either::Left(out) =
          select(operation.as_mut(), sleep(Duration::from_millis(delay))).await
      {
        return Ok(out);
      }
      first = false;
      self.due_li.pop_first();
      self.renew(sid).await?;
    }
    Ok(operation.await)
  }
}

pub struct StartupLease<'a> {
  pub mgr: &'a NodeShardMgr,
  pub mesh: &'a KvNodeMesh,
  pub core_idx: usize,
  pub spi_node: NodeId,
  pub ttl: u64,
}

pub async fn acquire_startup<L: LeaseSpi + Clone>(
  args: StartupLease<'_>,
  client: &mut L,
  grant_li: &mut BTreeMap<u64, LeaseGrant>,
  shard_li: &[u64],
  stop: &Shutdown,
) -> Result<()> {
  let StartupLease {
    mgr,
    mesh,
    core_idx,
    spi_node,
    ttl,
  } = args;
  let topo = &mesh.topo;
  let mut startup = Startup {
    mgr,
    mesh,
    lease_client: client.clone(),
    grant_li,
    due_li: BTreeSet::new(),
    ideal_remaining_ms: renew_schedule(ttl).1,
  };
  let boot = async {
    for &sid in shard_li {
      if shard_owner_core(sid, mesh.total_cores) != core_idx {
        continue;
      }
      let acquire = acquire_lease_bounded(
        client,
        AcquireLeaseOpts {
          shard: ShardId::new(sid),
          self_node: spi_node,
          budget: Duration::from_millis(ttl.saturating_add(5_000)),
          retry_quorum: true,
        },
        stop,
        |s| async move { Ok(Some(topo.shard_owner(s).await?.unwrap_or((spi_node, None)))) },
      );
      match startup.drive(acquire).await? {
        Ok(grant) => startup.install(grant)?,
        Err(AcquireErr::HeldByPeer { owner, .. }) => {
          log::info!(
            "kv boot skipping startup shard {sid} on node {}: already held by peer node {owner}",
            spi_node.0
          );
          continue;
        }
        Err(AcquireErr::StaleEpoch { detail, .. }) => {
          log::info!(
            "kv boot skipping startup shard {sid} on node {}: peer advanced epoch ({detail})",
            spi_node.0
          );
          continue;
        }
        Err(err) => return Err(Error::Server(err.to_string())),
      }
      startup
        .drive(mesh.register_shard_owner(sid, core_idx))
        .await?;
      if !startup.grant_li.contains_key(&sid) {
        mesh.remove_shard_owner(sid).await;
      }
    }
    let (_, startup_snap) = startup.drive(topo.snapshot()).await??;
    let member_li = build_roster_members(spi_node, &startup_snap);
    let grant_entries: Vec<(u64, Epoch)> = startup
      .grant_li
      .iter()
      .map(|(&shard_id, grant)| (shard_id, grant.epoch))
      .collect();
    for (shard_id, epoch) in grant_entries {
      if !startup.grant_li.contains_key(&shard_id) {
        continue;
      }
      if let Err(err) = startup
        .drive(install_shard_coverage_roster(
          mgr,
          ShardId::new(shard_id),
          epoch,
          member_li.clone(),
        ))
        .await?
      {
        if !startup.grant_li.contains_key(&shard_id) {
          continue;
        }
        return Err(Error::Server(format!(
          "shard {shard_id} core {core_idx} startup coverage roster install failed: {err}"
        )));
      }
    }
    loop {
      let now = startup.now()?;
      let Some(&(due, sid)) = startup.due_li.first() else {
        break;
      };
      if due > now {
        break;
      }
      startup.due_li.pop_first();
      startup.renew(sid).await?;
    }
    // A slow witness request may have outlived another shard. Never announce a stale grant.
    let now = startup.now()?;
    for &grant in startup.grant_li.values() {
      if startup.expiry(grant)? <= now {
        return Err(Error::Server(format!(
          "startup lease expired for shard {}",
          grant.shard.0
        )));
      }
    }
    Ok(())
  };
  match select(stop.wait(), boot).await {
    Either::Left(()) => Err(Error::Stopped),
    Either::Right(result) => result,
  }
}
