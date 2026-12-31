use core::{error::Error as StdError, hint::black_box};
use std::{
  collections::VecDeque,
  time::{Duration, Instant},
};

use ihash::{HashMap, HashMapExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConsensusCfg, Envelope, FIRST_STEP, Input, LEADER_PRIORITY, Msg, Proposal, Replica, Slot,
  ValueKey,
};

const SAMPLE_COUNT: usize = 15;
const WARMUP_DUR: Duration = Duration::from_millis(25);
const SAMPLE_TARGET_DUR: Duration = Duration::from_millis(15);

fn measure_ns_per_op<F>(mut op: F) -> (f64, f64, f64)
where
  F: FnMut(usize),
{
  let mut batch = 256usize;
  let warm_start = Instant::now();
  while warm_start.elapsed() < WARMUP_DUR {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let dt = t0.elapsed();
    if dt < Duration::from_millis(2) && batch < (1 << 18) {
      batch *= 2;
    }
  }

  let probe_t0 = Instant::now();
  for i in 0..batch {
    op(i);
  }
  let probe_ns = probe_t0.elapsed().as_nanos() as f64;
  if probe_ns > 0.0 {
    let target_ns = SAMPLE_TARGET_DUR.as_nanos() as f64;
    let scaled = ((batch as f64) * (target_ns / probe_ns)) as usize;
    batch = scaled.clamp(64, 1 << 18);
  }

  let mut sample_li = Vec::with_capacity(SAMPLE_COUNT);
  for _ in 0..SAMPLE_COUNT {
    let t0 = Instant::now();
    for i in 0..batch {
      op(i);
    }
    let elapsed_ns = t0.elapsed().as_nanos() as f64;
    sample_li.push(elapsed_ns / (batch as f64));
  }
  sample_li.sort_by(f64::total_cmp);
  let median = sample_li[sample_li.len() / 2];
  let p99_idx = ((sample_li.len() * 99) / 100).min(sample_li.len() - 1);
  let p99 = sample_li[p99_idx];
  let kops = if median > 0.0 {
    1_000_000.0 / median
  } else {
    0.0
  };
  (median, p99, kops)
}

fn make_group(node_count: u64) -> Result<(Vec<NodeId>, Vec<Replica>), Box<dyn StdError>> {
  let member_li: Vec<NodeId> = (1..=node_count).map(NodeId).collect();
  let mut replica_li = Vec::with_capacity(member_li.len());
  for &id in &member_li {
    let cfg = ConsensusCfg {
      self_id: id,
      member_li: member_li.clone(),
      retransmit_tick: 2,
      heartbeat_tick: 4,
      max_payload_byte: 4096,
    };
    replica_li.push(Replica::new(cfg)?);
  }
  Ok((member_li, replica_li))
}

fn bench_step_propose(
  node_count: u64,
  payload_byte: usize,
) -> Result<(f64, f64, f64), Box<dyn StdError>> {
  let payload = vec![0xABu8; payload_byte];
  let (_, mut replica_li) = make_group(node_count)?;
  let mut slot_seq = 0u64;
  Ok(measure_ns_per_op(|_| {
    if slot_seq >= 512 {
      if let Ok(snap_slot) = slot_seq.checked_sub(1).ok_or(()) {
        let _ = replica_li[0].compact_through(Slot(snap_slot), Vec::new());
      }
      if let Ok((_, fresh)) = make_group(node_count) {
        replica_li = fresh;
      }
      slot_seq = 0;
    }
    let out = replica_li[0]
      .step(Input::Propose {
        payload: payload.clone(),
      })
      .ok();
    black_box(out);
    slot_seq += 1;
  }))
}

fn bench_step_record_req(
  node_count: u64,
  payload_byte: usize,
) -> Result<(f64, f64, f64), Box<dyn StdError>> {
  let payload = vec![0xCDu8; payload_byte];
  let (_, mut replica_li) = make_group(node_count)?;
  let mut slot_idx = 0u64;
  Ok(measure_ns_per_op(|_| {
    if slot_idx >= 512 {
      if let Ok((_, fresh)) = make_group(node_count) {
        replica_li = fresh;
      }
      slot_idx = 0;
    }
    let env = Envelope {
      from: NodeId(1),
      to: NodeId(2),
      msg: Msg::RecordReq {
        slot: Slot(slot_idx),
        step: FIRST_STEP,
        cfg_epoch: 0,
        req_incarnation: 1,
        proposal: Proposal {
          priority: LEADER_PRIORITY,
          key: ValueKey {
            origin: NodeId(1),
            incarnation: 0,
            seq: slot_idx + 1,
          },
          payload: payload.clone(),
        },
      },
    };
    let out = replica_li[1].step(Input::Msg(env)).ok();
    black_box(out);
    slot_idx += 1;
  }))
}

fn bench_cluster_commit(
  node_count: u64,
  proposer_idx: usize,
  payload_byte: usize,
) -> Result<(f64, f64, f64), Box<dyn StdError>> {
  let payload = vec![0xEFu8; payload_byte];
  let (member_li, mut replica_li) = make_group(node_count)?;
  let mut id_to_idx: HashMap<NodeId, usize> = HashMap::with_capacity(member_li.len());
  for (i, &id) in member_li.iter().enumerate() {
    id_to_idx.insert(id, i);
  }
  let mut queue: VecDeque<Envelope> = VecDeque::with_capacity(128);
  let mut committed_in_epoch = 0u64;

  Ok(measure_ns_per_op(|_| {
    if committed_in_epoch >= 128 {
      let compact_at = replica_li[proposer_idx].committed_slot();
      if let Some(s) = compact_at {
        for r in &mut replica_li {
          if let Ok((_, Action::Persist { id, .. })) = r.compact_through(s, Vec::new()) {
            let _ = r.step(Input::Persisted(id));
          }
        }
      }
      committed_in_epoch = 0;
    }

    let mut ack_li = Vec::new();
    queue.clear();
    let mut commit_count = 0usize;
    if let Ok(act_li) = replica_li[proposer_idx].step(Input::Propose {
      payload: payload.clone(),
    }) {
      for act in act_li {
        match act {
          Action::Persist { id, then, .. } => {
            queue.extend(then);
            ack_li.push((proposer_idx, id));
          }
          Action::Send(env) => queue.push_back(env),
          Action::Commit { .. } => commit_count += 1,
          Action::Skip { .. }
          | Action::SnapshotInstalled(_)
          | Action::SnapshotMetaInstalled(_)
          | Action::ConfigChanged { .. }
          | Action::Dropped { .. }
          | Action::NeedSnapshot { .. } => {}
        }
      }
    }
    while let Some((idx, id)) = ack_li.pop() {
      if let Ok(follow) = replica_li[idx].step(Input::Persisted(id)) {
        for act in follow {
          if matches!(act, Action::Commit { .. }) {
            commit_count += 1;
          }
        }
      }
    }
    while let Some(env) = queue.pop_front() {
      if let Some(&idx) = id_to_idx.get(&env.to)
        && let Ok(act_li) = replica_li[idx].step(Input::Msg(env))
      {
        for act in act_li {
          match act {
            Action::Persist { id, then, .. } => {
              queue.extend(then);
              ack_li.push((idx, id));
            }
            Action::Send(next) => queue.push_back(next),
            Action::Commit { .. } => commit_count += 1,
            Action::Skip { .. }
            | Action::SnapshotInstalled(_)
            | Action::SnapshotMetaInstalled(_)
            | Action::ConfigChanged { .. }
            | Action::Dropped { .. }
            | Action::NeedSnapshot { .. } => {}
          }
        }
        while let Some((ack_idx, id)) = ack_li.pop() {
          if let Ok(follow) = replica_li[ack_idx].step(Input::Persisted(id)) {
            for act in follow {
              if matches!(act, Action::Commit { .. }) {
                commit_count += 1;
              }
            }
          }
        }
      }
    }
    black_box(commit_count);
    committed_in_epoch += 1;
  }))
}

fn main() -> Result<(), Box<dyn StdError>> {
  println!("quepaxa_io benchmark (median ns | p99 ns | k ops/s)");

  for &n in &[5u64, 9u64] {
    for &bytes in &[64usize, 1024usize] {
      let (med, p99, kops) = bench_step_propose(n, bytes)?;
      println!(
        "Replica::step(Propose)   n={n} len={bytes:4} : {med:8.1} ns | p99 {p99:8.1} ns | {kops:7.2} k/s"
      );

      let (med, p99, kops) = bench_step_record_req(n, bytes)?;
      println!(
        "Replica::step(RecordReq) n={n} len={bytes:4} : {med:8.1} ns | p99 {p99:8.1} ns | {kops:7.2} k/s"
      );

      let (med, p99, kops) = bench_cluster_commit(n, 0, bytes)?;
      println!(
        "SlotCommit(leader-fast)  n={n} len={bytes:4} : {med:8.1} ns | p99 {p99:8.1} ns | {kops:7.2} k/s"
      );
    }

    let (med, p99, kops) = bench_cluster_commit(n, 1, 64)?;
    println!(
      "SlotCommit(follower)     n={n} len=  64 : {med:8.1} ns | p99 {p99:8.1} ns | {kops:7.2} k/s"
    );
  }

  Ok(())
}
