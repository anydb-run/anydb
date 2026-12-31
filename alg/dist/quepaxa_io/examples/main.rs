use core::{error::Error as StdError, mem::take};
use std::collections::VecDeque;

use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, Envelope, Input, PersistMode, PersistRecord, Replica, Slot,
};

fn apply_actions(
  node: NodeId,
  act_li: Vec<Action>,
  disk: &mut Vec<PersistRecord>,
  queue: &mut VecDeque<Envelope>,
  ack_li: &mut Vec<(NodeId, quepaxa_io::PersistId)>,
  commit_li: &mut Vec<(NodeId, Slot, Vec<u8>)>,
) {
  for act in act_li {
    match act {
      Action::Persist {
        id,
        mode,
        records,
        then,
      } => {
        match mode {
          PersistMode::Append => disk.extend(records),
          PersistMode::Replace => *disk = records,
        }
        queue.extend(then);
        ack_li.push((node, id));
      }
      Action::Send(env) => queue.push_back(env),
      Action::Commit { slot, payload, .. } => commit_li.push((node, slot, payload)),
      Action::Skip { .. }
      | Action::SnapshotInstalled(_)
      | Action::SnapshotMetaInstalled(_)
      | Action::ConfigChanged { .. }
      | Action::Dropped { .. }
      | Action::NeedSnapshot { .. } => {}
    }
  }
}

fn main() -> Result<(), Box<dyn StdError>> {
  let member_li: Vec<NodeId> = (1..=5).map(NodeId).collect();
  let mut replica_map: HashMap<NodeId, Replica> = HashMap::with_capacity(member_li.len());
  let mut disk_map: HashMap<NodeId, Vec<PersistRecord>> = HashMap::with_capacity(member_li.len());

  for &id in &member_li {
    let cfg = ConsensusCfg {
      self_id: id,
      member_li: member_li.clone(),
      retransmit_tick: 2,
      heartbeat_tick: 4,
      max_payload_byte: 4096,
    };
    replica_map.insert(id, Replica::new(cfg)?);
    disk_map.insert(id, Vec::new());
  }

  let leader = NodeId(1);
  let mut queue: VecDeque<Envelope> = VecDeque::new();
  let mut ack_li = Vec::new();
  let mut commit_li: Vec<(NodeId, Slot, Vec<u8>)> = Vec::new();

  // Preferred leader proposes two commands on the single-round fast path.
  for cmd in [b"set:alpha=1".as_slice(), b"set:beta=2".as_slice()] {
    if let (Some(rep), Some(disk)) = (replica_map.get_mut(&leader), disk_map.get_mut(&leader)) {
      let act_li = rep.step(Input::Propose {
        payload: cmd.to_vec(),
      })?;
      apply_actions(
        leader,
        act_li,
        disk,
        &mut queue,
        &mut ack_li,
        &mut commit_li,
      );
    }

    while !ack_li.is_empty() || !queue.is_empty() {
      for (node, pid) in take(&mut ack_li) {
        if let (Some(rep), Some(disk)) = (replica_map.get_mut(&node), disk_map.get_mut(&node)) {
          let follow = rep.step(Input::Persisted(pid))?;
          apply_actions(node, follow, disk, &mut queue, &mut ack_li, &mut commit_li);
        }
      }
      if let Some(env) = queue.pop_front() {
        let target = env.to;
        if let (Some(rep), Some(disk)) = (replica_map.get_mut(&target), disk_map.get_mut(&target)) {
          let act_li = rep.step(Input::Msg(env))?;
          apply_actions(
            target,
            act_li,
            disk,
            &mut queue,
            &mut ack_li,
            &mut commit_li,
          );
        }
      }
    }
  }

  if let (Some(rep), Some(disk)) = (replica_map.get_mut(&leader), disk_map.get_mut(&leader)) {
    let (snap, action) = rep.compact_through(Slot(1), b"state-v2".to_vec())?;
    apply_actions(
      leader,
      vec![action],
      disk,
      &mut queue,
      &mut ack_li,
      &mut commit_li,
    );
    println!(
      "leader fast_path={} committed={:?} snap_through={:?} crc32={:#x} total_commit={}",
      rep.fast_path_count(),
      rep.committed_slot(),
      snap.through_slot,
      snap.crc32,
      commit_li.len()
    );
  }

  Ok(())
}
