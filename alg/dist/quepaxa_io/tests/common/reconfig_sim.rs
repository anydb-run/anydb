#[path = "cfg.rs"]
mod cfg;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

pub use cfg::cfg_for;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use memento_hash::NodeId;
use quepaxa_io::{
  Action, ConfigCmd, Envelope, Input, PersistMode, PersistRecord, Replica, Slot, ValueKey,
  VoterConfig,
};

pub struct ReconfigSim {
  pub genesis: Vec<NodeId>,
  pub node_li: Vec<NodeId>,
  pub learner_li: HashSet<NodeId>,
  pub replica_map: HashMap<NodeId, Replica>,
  pub disk_map: HashMap<NodeId, Vec<PersistRecord>>,
  pub decided_by_slot: BTreeMap<Slot, BTreeSet<Vec<u8>>>,
  pub decided_keys_by_slot: BTreeMap<Slot, BTreeSet<(ValueKey, Vec<u8>)>>,
  pub cfg_by_epoch: BTreeMap<u64, VoterConfig>,
  pub seen_cfg_by_node: BTreeMap<NodeId, BTreeSet<u64>>,
  pub blocked: HashSet<(NodeId, NodeId)>,
  pub queue: VecDeque<Envelope>,
}

impl ReconfigSim {
  pub fn new(genesis: &[NodeId]) -> Self {
    let mut replica_map = HashMap::with_capacity(genesis.len());
    let mut disk_map = HashMap::with_capacity(genesis.len());
    for &id in genesis {
      replica_map.insert(id, Replica::new(cfg_for(id, genesis)).unwrap());
      disk_map.insert(id, Vec::new());
    }
    Self {
      genesis: genesis.to_vec(),
      node_li: genesis.to_vec(),
      learner_li: HashSet::new(),
      replica_map,
      disk_map,
      decided_by_slot: BTreeMap::new(),
      decided_keys_by_slot: BTreeMap::new(),
      cfg_by_epoch: BTreeMap::new(),
      seen_cfg_by_node: BTreeMap::new(),
      blocked: HashSet::new(),
      queue: VecDeque::new(),
    }
  }

  pub fn add_candidate(&mut self, cand: NodeId) {
    let rep = Replica::new_learner(cfg_for(cand, &self.genesis)).unwrap();
    self.replica_map.insert(cand, rep);
    self.disk_map.insert(cand, Vec::new());
    self.learner_li.insert(cand);
    if !self.node_li.contains(&cand) {
      self.node_li.push(cand);
    }
  }

  pub fn isolate(&mut self, a: &[NodeId], b: &[NodeId]) {
    for &x in a {
      for &y in b {
        self.blocked.insert((x, y));
        self.blocked.insert((y, x));
      }
    }
  }

  pub fn heal(&mut self) {
    self.blocked.clear();
  }

  pub fn restart(&mut self, node: NodeId) {
    let tick_now = self.replica_map[&node].tick_now().saturating_add(1);
    let prev_committed = self.replica_map[&node].committed_slot();
    let disk = &self.disk_map[&node];
    let recovered = if self.learner_li.contains(&node) {
      Replica::recover_learner(cfg_for(node, &self.genesis), disk, tick_now).unwrap()
    } else {
      Replica::recover(cfg_for(node, &self.genesis), disk, tick_now).unwrap()
    };
    if let (Some(prev), Some(now)) = (prev_committed, recovered.committed_slot()) {
      assert!(now >= prev, "node {node} committed prefix shrank");
    }
    self.replica_map.insert(node, recovered);
  }

  pub fn apply_act(&mut self, node: NodeId, act_li: Vec<Action>) {
    let mut ack_li = Vec::new();
    for act in act_li {
      match act {
        Action::Persist {
          id,
          mode,
          records,
          then,
        } => {
          let disk = self.disk_map.entry(node).or_default();
          match mode {
            PersistMode::Append => disk.extend(records),
            PersistMode::Replace => *disk = records,
          }
          for env in then {
            if !self.blocked.contains(&(env.from, env.to)) {
              self.queue.push_back(env);
            }
          }
          ack_li.push(id);
        }
        Action::Send(env) => {
          if !self.blocked.contains(&(env.from, env.to)) {
            self.queue.push_back(env);
          }
        }
        Action::Commit { slot, key, payload } => {
          let key_set = self.decided_keys_by_slot.entry(slot).or_default();
          key_set.insert((key, payload.clone()));
          assert!(
            key_set.len() <= 1,
            "split brain (key, payload) at {slot}: {} distinct decisions",
            key_set.len()
          );
          let set = self.decided_by_slot.entry(slot).or_default();
          set.insert(payload);
          assert!(
            set.len() <= 1,
            "split brain at {slot}: {} distinct decisions",
            set.len()
          );
        }
        Action::Skip { slot } => {
          let set = self.decided_by_slot.entry(slot).or_default();
          set.insert(ConfigCmd::encode_noop());
          assert!(
            set.len() <= 1,
            "split brain at {slot}: {} distinct decisions",
            set.len()
          );
        }
        Action::ConfigChanged { cfg, .. } => {
          let fresh = self
            .seen_cfg_by_node
            .entry(node)
            .or_default()
            .insert(cfg.cfg_epoch);
          assert!(
            fresh,
            "duplicate ConfigChanged on {node} for epoch {}",
            cfg.cfg_epoch
          );
          if let Some(prev) = self.cfg_by_epoch.get(&cfg.cfg_epoch) {
            assert_eq!(
              prev, &cfg,
              "cross-replica ConfigChanged mismatch at epoch {}",
              cfg.cfg_epoch
            );
          } else {
            self.cfg_by_epoch.insert(cfg.cfg_epoch, cfg);
          }
        }
        Action::NeedSnapshot { .. }
        | Action::SnapshotInstalled(_)
        | Action::SnapshotMetaInstalled(_)
        | Action::Dropped { .. } => {}
      }
    }
    for id in ack_li {
      let follow = self
        .replica_map
        .get_mut(&node)
        .unwrap()
        .step(Input::Persisted(id))
        .unwrap();
      if !follow.is_empty() {
        self.apply_act(node, follow);
      }
    }
  }

  pub fn settle(&mut self, rounds: usize) {
    let ids = self.node_li.clone();
    for _ in 0..rounds {
      for &id in &ids {
        let acts = self
          .replica_map
          .get_mut(&id)
          .unwrap()
          .step(Input::Tick)
          .unwrap();
        self.apply_act(id, acts);
      }
      let mut n = 0usize;
      while let Some(env) = self.queue.pop_front() {
        if n >= 4_000 {
          break;
        }
        n += 1;
        if self.blocked.contains(&(env.from, env.to)) {
          continue;
        }
        let target = env.to;
        if let Some(rep) = self.replica_map.get_mut(&target) {
          let acts = rep.step(Input::Msg(env)).unwrap();
          self.apply_act(target, acts);
        }
      }
    }
  }
}
