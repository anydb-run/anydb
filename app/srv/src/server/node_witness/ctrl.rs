//! Witness control command dispatch, default timing resolution, and WAL NOCOW helpers.

use core::time::Duration;
use std::path::Path;
#[cfg(unix)]
use std::{fs::File, os::fd::AsRawFd};

use anydb_cluster_consensus::WitnessNetCfg;
#[cfg(unix)]
use hio::fs::{open_opt, try_set_nocow_fd};
use hio_chan::{MAsyncTx, mpmc};

use super::{
  ActiveWitnessNode, WitnessCtrlCmd, WitnessStatus,
  relay::{build_control_endpoint_set, cluster_memento_node_id},
};
use crate::error::{Error, Result};

const DEFAULT_WITNESS_TICK_MS: u64 = 100;
const MIN_WITNESS_TICK_MS: u64 = 10;
const DEFAULT_WITNESS_HEARTBEAT_TICKS: u64 = 20;
const DEFAULT_WITNESS_RETRANSMIT_TICKS: u64 = 10;

pub(super) fn resolve_witness_timing(
  heartbeat_ms: Option<u64>,
  net_cfg: &mut WitnessNetCfg,
) -> Result<(u64, u64)> {
  match heartbeat_ms {
    Some(0) => Err(Error::Invalid(String::from(
      "consensus.heartbeat_ms must be greater than zero",
    ))),
    Some(hb_ms) => {
      let tick_ms = (hb_ms / 2).clamp(MIN_WITNESS_TICK_MS, 50);
      net_cfg.tick_interval = Duration::from_millis(tick_ms);
      let hb_ticks = (hb_ms / tick_ms).max(1);
      let retransmit_ticks = (hb_ticks / 2).max(1);
      Ok((hb_ticks, retransmit_ticks))
    }
    None => {
      // Quiet default: 100 ms ticks, 2000 ms heartbeats (0 within the 1.6s quiesce
      // window), and 1000 ms retransmit while active.
      net_cfg.tick_interval = Duration::from_millis(DEFAULT_WITNESS_TICK_MS);
      Ok((
        DEFAULT_WITNESS_HEARTBEAT_TICKS,
        DEFAULT_WITNESS_RETRANSMIT_TICKS,
      ))
    }
  }
}

pub(super) fn try_set_dir_nocow(dir: &Path) {
  #[cfg(unix)]
  if let Ok(dir_file) = File::open(dir)
    && let Err(err) = try_set_nocow_fd(dir_file.as_raw_fd())
  {
    log::warn!("witness dir nocow failed on {}: {err}", dir.display());
  }
  #[cfg(not(unix))]
  let _ = dir;
}

pub(super) async fn try_set_empty_wal_nocow(wal_path: &Path) {
  #[cfg(unix)]
  if let Ok(wal_file) = open_opt().read(true).open(wal_path).await {
    if let Ok(st) = wal_file.stat().await
      && st.size == 0
      && let Err(err) = try_set_nocow_fd(wal_file.as_raw_fd())
    {
      log::warn!("witness wal nocow failed on {}: {err}", wal_path.display());
    }
    let _ = wal_file.close().await;
  }
  #[cfg(not(unix))]
  let _ = wal_path;
}

fn send_ctrl_reply<T: Send>(op: &str, reply: MAsyncTx<mpmc::One<T>>, val: T) {
  if reply.try_send(val).is_err() {
    log::debug!("witness ctrl `{op}` caller dropped reply channel");
  }
}

pub(super) async fn exec_witness_ctrl(witness: &ActiveWitnessNode, cmd: WitnessCtrlCmd) {
  match cmd {
    WitnessCtrlCmd::Status { reply } => {
      let st = WitnessStatus {
        self_id: witness.self_id().0,
        local_addr: witness.local_addr().to_string(),
        member_li: witness.member_li().into_iter().map(|n| n.0).collect(),
        comm_peer_li: witness.comm_peer_li().into_iter().map(|n| n.0).collect(),
        fenced: witness.is_fenced(),
        committed_slot: witness.committed_slot().map(|s| s.0),
        term: witness.incarnation(),
        member_epoch: witness.cfg_epoch(),
        local_addr_li: witness
          .local_addr_li()
          .iter()
          .map(ToString::to_string)
          .collect(),
      };
      send_ctrl_reply("status", reply, Ok(st));
    }
    WitnessCtrlCmd::AddCandidate {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness
          .add_candidate(mid, addr)
          .map_err(|err| Error::Server(format!("witness add_candidate `{peer_id}` failed: {err}")))
      });
      send_ctrl_reply("add_candidate", reply, res);
    }
    WitnessCtrlCmd::AddCandidateEndpoints {
      peer_id,
      addr_li,
      reply,
    } => {
      let res = (|| -> Result<()> {
        let mid = cluster_memento_node_id(peer_id)?;
        let ep_set = build_control_endpoint_set(addr_li, None)?;
        witness.add_candidate_endpoints(mid, ep_set).map_err(|err| {
          Error::Server(format!(
            "witness add_candidate_endpoints `{peer_id}` failed: {err}"
          ))
        })
      })();
      send_ctrl_reply("add_candidate_endpoints", reply, res);
    }
    WitnessCtrlCmd::TrySetPeerAddr {
      peer_id,
      addr,
      reply,
    } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness.try_set_peer_addr(mid, addr).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_addr `{peer_id}` failed: {err}"
          ))
        })
      });
      send_ctrl_reply("try_set_peer_addr", reply, res);
    }
    WitnessCtrlCmd::TrySetPeerEndpoints {
      peer_id,
      addr_li,
      reply,
    } => {
      let res = (|| -> Result<()> {
        let mid = cluster_memento_node_id(peer_id)?;
        let ep_set = build_control_endpoint_set(addr_li, None)?;
        witness.try_set_peer_endpoints(mid, ep_set).map_err(|err| {
          Error::Server(format!(
            "witness try_set_peer_endpoints `{peer_id}` failed: {err}"
          ))
        })
      })();
      send_ctrl_reply("try_set_peer_endpoints", reply, res);
    }
    WitnessCtrlCmd::BeginReconfig {
      target_voters,
      candidate_addrs,
      reply,
    } => {
      let res = (|| -> Result<_> {
        let voters = target_voters
          .into_iter()
          .map(cluster_memento_node_id)
          .collect::<Result<Vec<_>>>()?;
        let cands = candidate_addrs
          .into_iter()
          .map(|(id, addr)| cluster_memento_node_id(id).map(|mid| (mid, addr)))
          .collect::<Result<Vec<_>>>()?;
        Ok((voters, cands))
      })();
      let outcome = match res {
        Ok((voters, cands)) => witness
          .begin_reconfig(voters, cands)
          .await
          .map_err(|err| Error::Server(format!("witness begin_reconfig failed: {err}"))),
        Err(err) => Err(err),
      };
      send_ctrl_reply("begin_reconfig", reply, outcome);
    }
    WitnessCtrlCmd::BeginReconfigEndpoints {
      target_voter_li,
      candidate_li,
      reply,
    } => {
      let res = (|| -> Result<_> {
        let voters = target_voter_li
          .into_iter()
          .map(cluster_memento_node_id)
          .collect::<Result<Vec<_>>>()?;
        let cands = candidate_li
          .into_iter()
          .map(|(id, addr_li)| {
            Ok((
              cluster_memento_node_id(id)?,
              build_control_endpoint_set(addr_li, None)?,
            ))
          })
          .collect::<Result<Vec<_>>>()?;
        Ok((voters, cands))
      })();
      let outcome = match res {
        Ok((voters, cands)) => witness
          .begin_reconfig_endpoints(voters, cands)
          .await
          .map_err(|err| Error::Server(format!("witness begin_reconfig_endpoints failed: {err}"))),
        Err(err) => Err(err),
      };
      send_ctrl_reply("begin_reconfig_endpoints", reply, outcome);
    }
    WitnessCtrlCmd::RemoveCandidate { peer_id, reply } => {
      let res = cluster_memento_node_id(peer_id).and_then(|mid| {
        witness.remove_candidate(mid).map_err(|err| {
          Error::Server(format!(
            "witness remove_candidate `{peer_id}` failed: {err}"
          ))
        })
      });
      send_ctrl_reply("remove_candidate", reply, res);
    }
  }
}
