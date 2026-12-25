//! Core-0 lock-free topology coordinator handle (`NodeTopoCoord`).

use core::{result::Result as CoreResult, time::Duration};

use anydb_cluster_topo::{TopoOp, TopoSnapshot};
use anydb_net::Shutdown;
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_type::{Epoch, Locality, NodeEndpointSet, NodeId, ShardId, TopoVer};
use hio::{Either, select, time::sleep, try_spawn_local_in};
use hio_chan::{CloseHandle, MAsyncRx, MAsyncTx, mpmc};

use super::{
  MemberUpdate, TopoSyncPayload, WireShardGrant,
  state::{
    MutReply, OwnedShardsReply, ShardOwnerOpt, SnapTuple, SyncWaiterReply, TopoMut, TopoMutOut,
    TopoState,
  },
};
use crate::{
  error::{Error, Result},
  server::{bootstrap::ListenerHandle, node::now_ms, sched::BACKGROUND_GROUP},
};

pub(in crate::server) enum TopoWaitErr {
  TooManyWaiters,
  Other(Error),
}

impl From<Error> for TopoWaitErr {
  fn from(err: Error) -> Self {
    Self::Other(err)
  }
}

type WaitSyncIdReply = MAsyncTx<mpmc::One<CoreResult<u64, TopoWaitErr>>>;

enum TopoCoordCmd {
  Mut {
    cmd: TopoMut,
    reply: Option<MutReply>,
  },
  BuildSnapshot(MAsyncTx<mpmc::One<Result<SnapTuple>>>),
  OwnedShards {
    id: NodeId,
    reply: OwnedShardsReply,
  },
  ShardOwner {
    shard: ShardId,
    reply: MAsyncTx<mpmc::One<ShardOwnerOpt>>,
  },
  WaitForSync {
    min_ver: u64,
    wid_tx: WaitSyncIdReply,
    reply: SyncWaiterReply,
  },
  CancelAndSync {
    waiter_id: u64,
    min_ver: u64,
    reply: SyncWaiterReply,
  },
  CancelWaiter {
    waiter_id: u64,
  },
  WaiterCount(MAsyncTx<mpmc::One<usize>>),
}

fn handle_coord_cmd(state: &mut TopoState, cmd: TopoCoordCmd) {
  match cmd {
    TopoCoordCmd::Mut { cmd, reply } => {
      let res = state.exec(cmd);
      if let Some(tx) = reply {
        let _ = tx.try_send(res);
      }
    }
    TopoCoordCmd::BuildSnapshot(reply) => {
      let _ = reply.try_send(Ok(state.snapshot()));
    }
    TopoCoordCmd::OwnedShards { id, reply } => {
      let _ = reply.try_send(state.owned_shards_for(id));
    }
    TopoCoordCmd::ShardOwner { shard, reply } => {
      let _ = reply.try_send(state.shard_owner(shard));
    }
    TopoCoordCmd::WaitForSync {
      min_ver,
      wid_tx,
      reply,
    } => match state.register_waiter(min_ver, reply) {
      Ok(Some(wid)) => {
        let _ = wid_tx.try_send(Ok(wid));
      }
      Ok(None) => {
        let _ = wid_tx.try_send(Ok(0));
      }
      Err(_) => {
        let _ = wid_tx.try_send(Err(TopoWaitErr::TooManyWaiters));
      }
    },
    TopoCoordCmd::CancelAndSync {
      waiter_id,
      min_ver,
      reply,
    } => {
      if waiter_id != 0 {
        state.cancel_waiter(waiter_id);
      }
      let _ = reply.try_send(Ok(state.sync_since(min_ver)));
    }
    TopoCoordCmd::CancelWaiter { waiter_id } => state.cancel_waiter(waiter_id),
    TopoCoordCmd::WaiterCount(reply) => {
      let _ = reply.try_send(state.sweep_closed_waiters());
    }
  }
}

struct WaiterDropGuard {
  cmd_tx: MAsyncTx<mpmc::Ring<TopoCoordCmd>>,
  waiter_id: u64,
  armed: bool,
}

impl Drop for WaiterDropGuard {
  fn drop(&mut self) {
    if self.armed && self.waiter_id != 0 {
      let _ = self.cmd_tx.try_send(TopoCoordCmd::CancelWaiter {
        waiter_id: self.waiter_id,
      });
    }
  }
}

/// Authoritative lock-free topology coordinator handle backed by a Core-0 `hio_chan` actor.
#[derive(Clone)]
pub struct NodeTopoCoord {
  cmd_tx: MAsyncTx<mpmc::Ring<TopoCoordCmd>>,
  cmd_rx: MAsyncRx<mpmc::Ring<TopoCoordCmd>>,
  init_shard_count: u32,
  stopped_tx_slot: MAsyncRx<mpmc::One<CloseHandle<mpmc::Null>>>,
  stopped_rx: MAsyncRx<mpmc::Null>,
}

async fn send_topo_cmd(
  tx: &MAsyncTx<mpmc::Ring<TopoCoordCmd>>,
  cmd: TopoCoordCmd,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> bool {
  matches!(
    select(stopped_rx.recv(), tx.send(cmd)).await,
    Either::Right(Ok(()))
  )
}

async fn recv_topo_one<T: Send>(
  rx: MAsyncRx<mpmc::One<T>>,
  stopped_rx: &MAsyncRx<mpmc::Null>,
) -> Option<T> {
  match select(stopped_rx.recv(), rx.recv()).await {
    Either::Left(_) => None,
    Either::Right(res) => res.ok(),
  }
}

impl NodeTopoCoord {
  /// Creates an empty topology coordinator with `shard_count` virtual shards.
  #[must_use]
  pub fn new(shard_count: u32) -> Self {
    let (cmd_tx, cmd_rx) = mpmc::bounded_async(256);
    let (stx, srx) = mpmc::null_async();
    let (slot_tx, slot_rx) = mpmc::one_async();
    let _ = slot_tx.try_send(stx);
    Self {
      cmd_tx,
      cmd_rx,
      init_shard_count: shard_count.max(1),
      stopped_tx_slot: slot_rx,
      stopped_rx: srx,
    }
  }

  /// Spawns the single `!Send` Core-0 actor owning authoritative `TopoView` state.
  pub fn spawn_actor(&self, stop: &Shutdown) -> Result<ListenerHandle> {
    let (rx, actor_stop, stopped_tx) = (
      self.cmd_rx.clone(),
      stop.clone(),
      self.stopped_tx_slot.try_recv().ok(),
    );
    let mut state = TopoState::new(self.init_shard_count);
    try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _stop_guard = stopped_tx;
      loop {
        match select(actor_stop.wait(), rx.recv()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(cmd)) => handle_coord_cmd(&mut state, cmd),
        }
      }
      while let Ok(cmd) = rx.try_recv() {
        drop(cmd);
      }
      state.clear_waiters("topology coordinator stopped");
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn topo coord actor: {err}")))
  }

  /// Returns `true` after the Core-0 coordinator actor has stopped and closed its lifecycle guard.
  #[must_use]
  pub fn is_stopped(&self) -> bool {
    self.stopped_rx.is_closed()
  }

  async fn request_cmd<R: Send>(
    &self,
    make: impl FnOnce(MAsyncTx<mpmc::One<R>>) -> TopoCoordCmd,
    label: &str,
  ) -> Result<R> {
    let (tx, rx) = mpmc::one_async();
    if !send_topo_cmd(&self.cmd_tx, make(tx), &self.stopped_rx).await {
      return Err(Error::Server(String::from("topology coordinator closed")));
    }
    recv_topo_one(rx, &self.stopped_rx)
      .await
      .ok_or_else(|| Error::Server(format!("{label} reply dropped")))
  }

  async fn call_mut(&self, cmd: TopoMut, label: &str) -> Result<TopoMutOut> {
    self
      .request_cmd(
        |reply| TopoCoordCmd::Mut {
          cmd,
          reply: Some(reply),
        },
        label,
      )
      .await?
  }

  async fn send_mut(&self, cmd: TopoMut) {
    let _ = send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::Mut { cmd, reply: None },
      &self.stopped_rx,
    )
    .await;
  }

  pub async fn set_shard_count(&self, shard_count: u32) {
    self.send_mut(TopoMut::SetShardCount(shard_count)).await;
  }

  pub async fn upsert_member(&self, update: MemberUpdate) {
    self
      .send_mut(TopoMut::Announce {
        update,
        grant_li: Vec::new(),
        shard_count: 0,
        now: now_ms(),
      })
      .await;
  }

  pub async fn upsert_shard_grant(&self, shard: ShardId, owner: NodeId, epoch: Epoch) {
    self
      .send_mut(TopoMut::UpsertGrant {
        shard,
        owner,
        epoch,
      })
      .await;
  }

  pub async fn remove_shard_grant(&self, shard: ShardId, owner: NodeId) {
    self.send_mut(TopoMut::RemoveGrant { shard, owner }).await;
  }

  pub async fn merge_snapshot(&self, shard_count: u32, snap: TopoSnapshot) {
    self
      .send_mut(TopoMut::MergeSnapshot {
        shard_count,
        snap: Box::new(snap),
      })
      .await;
  }

  pub async fn allocate_incarnation(
    &self,
    id: NodeId,
    net: (Locality, NodeEndpointSet),
    roles: NodeRoleMask,
    ready_roles: NodeRoleMask,
    active: bool,
  ) -> Result<u64> {
    let (inc, ..) = self
      .allocate_incarnation_with_snapshot(id, net, roles, ready_roles, active)
      .await?;
    Ok(inc)
  }

  pub async fn allocate_incarnation_with_snapshot(
    &self,
    id: NodeId,
    net: (Locality, NodeEndpointSet),
    roles: NodeRoleMask,
    ready_roles: NodeRoleMask,
    active: bool,
  ) -> Result<(u64, u64, u32, TopoSnapshot)> {
    let (locality, endpoint_li) = net;
    match self
      .call_mut(
        TopoMut::AllocInc {
          id,
          locality,
          endpoint_li,
          roles,
          ready_roles,
          active,
          now: now_ms(),
        },
        "alloc_inc",
      )
      .await?
    {
      TopoMutOut::Inc(inc, ver, sc, snap) => Ok((inc, ver, sc, snap)),
      _ => Err(Error::Server(String::from("unexpected alloc_inc reply"))),
    }
  }

  pub async fn authoritative_announce(
    &self,
    update: MemberUpdate,
    grant_li: Vec<WireShardGrant>,
    shard_count: u32,
  ) -> Result<(u32, TopoSnapshot)> {
    match self
      .call_mut(
        TopoMut::Announce {
          update,
          grant_li,
          shard_count,
          now: now_ms(),
        },
        "announce",
      )
      .await?
    {
      TopoMutOut::Snap(sc, snap) => Ok((sc, snap)),
      _ => Err(Error::Server(String::from("unexpected announce reply"))),
    }
  }

  pub async fn update_member_endpoints(
    &self,
    id: NodeId,
    incarnation: u64,
    endpoint_li: NodeEndpointSet,
    expected_ver: TopoVer,
  ) -> Result<bool> {
    Ok(matches!(
      self
        .call_mut(
          TopoMut::UpdateEndpoints {
            id,
            incarnation,
            endpoint_li,
            expected_ver,
            now: now_ms(),
          },
          "update_endpoints",
        )
        .await?,
      TopoMutOut::Changed(true)
    ))
  }

  pub async fn begin_drain_member(&self, id: NodeId, incarnation: u64) -> Result<()> {
    self
      .call_mut(
        TopoMut::BeginDrain {
          id,
          incarnation,
          now: now_ms(),
        },
        "begin_drain",
      )
      .await
      .map(|_| ())
  }

  pub async fn mark_down_member(&self, id: NodeId, incarnation: u64) -> Result<()> {
    self
      .call_mut(
        TopoMut::MarkDown {
          id,
          incarnation,
          now: now_ms(),
        },
        "mark_down",
      )
      .await
      .map(|_| ())
  }

  pub async fn apply_ops(&self, op_li: Vec<TopoOp>) -> Result<bool> {
    Ok(matches!(
      self.call_mut(TopoMut::ApplyOps(op_li), "apply_ops").await?,
      TopoMutOut::Changed(true)
    ))
  }

  pub async fn build_snapshot(&self) -> Result<(u64, u32, TopoSnapshot)> {
    self
      .request_cmd(TopoCoordCmd::BuildSnapshot, "snapshot")
      .await?
  }

  pub async fn snapshot(&self) -> Result<(u32, TopoSnapshot)> {
    let (_, sc, snap) = self.build_snapshot().await?;
    Ok((sc, snap))
  }

  pub async fn owned_shards_for(&self, id: NodeId) -> Result<(u32, Vec<u64>)> {
    self
      .request_cmd(|reply| TopoCoordCmd::OwnedShards { id, reply }, "owned")
      .await
  }

  pub async fn shard_owner(&self, shard: ShardId) -> Result<Option<(NodeId, Option<Epoch>)>> {
    self
      .request_cmd(|reply| TopoCoordCmd::ShardOwner { shard, reply }, "owner")
      .await
  }

  pub async fn pending_waiter_count(&self) -> Result<usize> {
    Ok(
      self
        .request_cmd(TopoCoordCmd::WaiterCount, "waiters")
        .await
        .unwrap_or(0),
    )
  }

  pub async fn wait_for_update(&self, min_ver: u64, wait_dur: Duration) {
    if let Err(TopoWaitErr::Other(err)) = self.wait_for_sync(min_ver, wait_dur).await {
      log::debug!("topology wait_for_update failed: {err}");
    }
  }

  pub(in crate::server) async fn wait_for_sync(
    &self,
    min_ver: u64,
    wait_dur: Duration,
  ) -> CoreResult<TopoSyncPayload, TopoWaitErr> {
    let ((wid_tx, wid_rx), (reply_tx, reply_rx)) = (mpmc::one_async(), mpmc::one_async());
    if !send_topo_cmd(
      &self.cmd_tx,
      TopoCoordCmd::WaitForSync {
        min_ver,
        wid_tx,
        reply: reply_tx,
      },
      &self.stopped_rx,
    )
    .await
    {
      return Err(TopoWaitErr::Other(Error::Server(String::from(
        "topology coordinator closed",
      ))));
    }
    let wid = recv_topo_one(wid_rx, &self.stopped_rx)
      .await
      .ok_or_else(|| TopoWaitErr::Other(Error::Server(String::from("closed"))))??;
    let mut guard = WaiterDropGuard {
      cmd_tx: self.cmd_tx.clone(),
      waiter_id: wid,
      armed: wid != 0,
    };
    match select(recv_topo_one(reply_rx, &self.stopped_rx), sleep(wait_dur)).await {
      Either::Left(Some(res)) => {
        guard.armed = false;
        res.map_err(TopoWaitErr::Other)
      }
      Either::Left(None) => {
        guard.armed = false;
        Err(TopoWaitErr::Other(Error::Server(String::from(
          "topology coordinator closed",
        ))))
      }
      Either::Right(()) => {
        guard.armed = false;
        self
          .request_cmd(
            |reply| TopoCoordCmd::CancelAndSync {
              waiter_id: wid,
              min_ver,
              reply,
            },
            "cancel sync",
          )
          .await?
          .map_err(TopoWaitErr::Other)
      }
    }
  }
}
