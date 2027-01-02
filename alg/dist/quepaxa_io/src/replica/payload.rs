//! Zero-clone shared payload interning and key-only decision resolution for [`Replica`].

use std::rc::Rc;

use memento_hash::NodeId;

use super::{Replica, types::StepBuf};
use crate::{
  error::{ConsensusErr, ConsensusResult},
  msg::{Envelope, Msg},
  proposal::{DecidedKey, Proposal, SharedBytes, SharedProposal, Slot, ValueKey},
  replica::Action,
};

const MAX_PAYLOAD_CACHE_ENTRIES: usize = 4096;

impl Replica {
  #[inline]
  pub(super) fn intern_shared(
    &mut self,
    key: ValueKey,
    payload: SharedBytes,
  ) -> ConsensusResult<SharedBytes> {
    self.cache_payload(key, payload)
  }

  #[inline]
  pub(super) fn intern_proposal(&mut self, proposal: Proposal) -> ConsensusResult<SharedProposal> {
    if let Some(existing) = self.payload_cache.get(&proposal.key) {
      if existing.as_ref() == proposal.payload.as_slice() {
        return Ok(SharedProposal::new(
          proposal.priority,
          proposal.key,
          Rc::clone(existing),
        ));
      }
      return Err(ConsensusErr::PayloadConflict(proposal.key));
    }
    let shared = SharedProposal::from_proposal(proposal);
    let _ = self.cache_payload(shared.key, shared.clone_payload())?;
    Ok(shared)
  }

  #[inline]
  pub(super) fn intern_proposal_ref(
    &mut self,
    proposal: &Proposal,
  ) -> ConsensusResult<SharedProposal> {
    if let Some(existing) = self.payload_cache.get(&proposal.key) {
      if existing.as_ref() == proposal.payload.as_slice() {
        return Ok(SharedProposal::new(
          proposal.priority,
          proposal.key,
          Rc::clone(existing),
        ));
      }
      return Err(ConsensusErr::PayloadConflict(proposal.key));
    }
    let shared = SharedProposal::new(
      proposal.priority,
      proposal.key,
      Rc::from(proposal.payload.as_slice()),
    );
    let _ = self.cache_payload(shared.key, shared.clone_payload())?;
    Ok(shared)
  }

  #[inline]
  fn cache_payload(&mut self, key: ValueKey, payload: SharedBytes) -> ConsensusResult<SharedBytes> {
    if let Some(existing) = self.payload_cache.get(&key) {
      if existing.as_ref() == payload.as_ref() {
        return Ok(Rc::clone(existing));
      }
      return Err(ConsensusErr::PayloadConflict(key));
    }
    while self.payload_cache.len() >= MAX_PAYLOAD_CACHE_ENTRIES {
      let Some(old_key) = self.payload_order.pop_front() else {
        break;
      };
      self.payload_cache.remove(&old_key);
    }
    if self.payload_order.len() >= MAX_PAYLOAD_CACHE_ENTRIES * 2 {
      self.compact_payload_order();
    }
    self.payload_order.push_back(key);
    self.payload_cache.insert(key, Rc::clone(&payload));
    Ok(payload)
  }

  #[inline]
  fn compact_payload_order(&mut self) {
    self
      .payload_order
      .retain(|k| self.payload_cache.contains_key(k));
  }

  #[inline]
  pub(super) fn clear_payload_cache(&mut self) {
    self.payload_cache.clear();
    self.payload_order.clear();
  }

  pub(super) fn finish_payload_prune(&mut self) {
    if self.decided_map.is_empty()
      && self.register_map.is_empty()
      && self.proposer_map.is_empty()
      && self.live_proposals.is_empty()
    {
      self.clear_payload_cache();
    } else if self.payload_cache.is_empty() {
      self.payload_order.clear();
    } else if self.payload_order.len() > MAX_PAYLOAD_CACHE_ENTRIES * 2 {
      self.compact_payload_order();
    }
  }

  /// Returns the shared payload handle cached for `key`, if present locally.
  #[must_use]
  pub fn shared_payload_by_key(&self, key: ValueKey) -> Option<SharedBytes> {
    self.payload_cache.get(&key).cloned()
  }

  /// Returns the number of cached payloads retained for zero-clone reuse.
  #[must_use]
  pub fn cached_payload_count(&self) -> usize {
    self.payload_cache.len()
  }

  /// Returns the highest durably committed frontier slot (`durable_next_commit_slot`).
  #[inline]
  #[must_use]
  pub const fn durable_next_commit_slot(&self) -> Slot {
    Slot(self.durable_next_commit_slot)
  }

  /// Returns compact metadata for decided `slot` without cloning payload bytes.
  #[must_use]
  pub fn decided_key(&self, slot: Slot) -> Option<DecidedKey> {
    self.decided_map.get(&slot).map(|prop| DecidedKey {
      slot,
      priority: prop.priority,
      key: prop.key,
    })
  }

  /// Returns the zero-clone shared decided proposal stored at `slot`, if present.
  #[must_use]
  pub fn decided_shared(&self, slot: Slot) -> Option<&SharedProposal> {
    self.decided_map.get(&slot)
  }

  /// Proposes an already reference-counted payload buffer without copying payload bytes at ingress.
  ///
  /// # Errors
  ///
  /// Returns [`ConsensusErr`] when fenced, non-voter, oversized, reserved, reconfiguring, or full.
  pub fn propose_shared(
    &mut self,
    payload: SharedBytes,
  ) -> ConsensusResult<(ValueKey, Vec<Action>)> {
    if self.fenced {
      return Err(ConsensusErr::Fenced);
    }
    let mut out = Vec::new();
    let key = self.on_propose_shared(payload, &mut out)?;
    Ok((key, out))
  }

  /// Applies a key-only `Decided` notification without transporting payload bytes.
  ///
  /// The payload is resolved from local cache state; when the value was never replicated
  /// locally the replica asks the sender for catch-up instead of deciding without bytes.
  pub(super) fn on_decided_key_only(
    &mut self,
    from: NodeId,
    slot: Slot,
    priority: u64,
    key: ValueKey,
    out: &mut Vec<Action>,
  ) {
    let meta = DecidedKey {
      slot,
      priority,
      key,
    };
    match self.try_decide_key_with_fence(meta) {
      Ok(Some(act_li)) => out.extend(act_li),
      Ok(None) => {
        if !self.comm_peer_contains(from) {
          return;
        }
        self.peer_seen.insert(from);
        if let Some(prev) = slot.0.checked_sub(1) {
          self.note_peer_committed(from, Slot(prev));
        }
        out.push(Action::Send(Envelope {
          from: self.self_id,
          to: from,
          msg: Msg::CatchUpReq { from_slot: slot },
        }));
      }
      Err(dropped) => out.extend(dropped),
    }
  }

  /// Resolves a key-only decision, returning any [`Action::Dropped`] produced on a conflict fence.
  pub(super) fn try_decide_key_with_fence(
    &mut self,
    meta: DecidedKey,
  ) -> Result<Option<Vec<Action>>, Vec<Action>> {
    if let Some(existing) = self.decided_map.get(&meta.slot) {
      if existing.key != meta.key {
        return Err(self.fence());
      }
      return Ok(Some(Vec::new()));
    }
    if self.snap_through.is_some_and(|s| meta.slot <= s)
      || self.pending_install_through.is_some_and(|s| meta.slot <= s)
    {
      return Ok(Some(Vec::new()));
    }
    let Some(payload) = self.lookup_local_payload(meta.slot, meta.key) else {
      return Ok(None);
    };
    if payload.len() > self.max_payload_byte {
      return Ok(None);
    }
    let shared = SharedProposal::new(meta.priority, meta.key, payload);
    let mut buf = StepBuf::new(self.next_commit_slot);
    self.finish_decision_shared(meta.slot, shared, false, &mut buf);
    let mut out = Vec::new();
    self.flush_step_buf(buf, &mut out);
    Ok(Some(out))
  }

  fn lookup_local_payload(&self, slot: Slot, key: ValueKey) -> Option<SharedBytes> {
    if let Some(cached) = self.payload_cache.get(&key) {
      return Some(Rc::clone(cached));
    }
    if let Some(proposer) = self.proposer_map.get(&slot)
      && proposer.working_shared().key == key
    {
      return Some(proposer.working_shared().clone_payload());
    }
    self.register_map.get(&slot).and_then(|entry| {
      [
        &entry.register.first,
        &entry.register.agg,
        &entry.register.prev_agg,
      ]
      .into_iter()
      .flatten()
      .find(|p| p.key == key)
      .map(|p| Rc::from(p.payload.as_slice()))
    })
  }
}
