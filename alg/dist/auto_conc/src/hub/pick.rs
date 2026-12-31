//! Slot eligibility and selection helpers.

use super::FastRes;
use crate::{
  queue::{Prio, WaitQueue},
  slot::Slot,
  slot_set::SlotSet,
};

pub(in crate::hub) fn check_avoid_state(slot_li: &[Slot], avoid: &SlotSet) -> Option<FastRes> {
  let mut any_alive = false;
  let mut any_eligible = false;
  for (i, slot) in slot_li.iter().enumerate() {
    if slot.cap() > 0 {
      any_alive = true;
      if !avoid.has(i) {
        any_eligible = true;
        break;
      }
    }
  }
  if !any_alive {
    Some(FastRes::AllDead)
  } else if !any_eligible {
    Some(FastRes::Exhausted)
  } else {
    None
  }
}

pub(in crate::hub) fn pick_slot(
  slot_li: &[Slot],
  now_ms: u64,
  avoid: &SlotSet,
  wait_q: &WaitQueue,
  prio: Prio,
  before: Option<u32>,
) -> Option<usize> {
  let mut best: Option<(usize, (u8, f32))> = None;
  for (idx, slot) in slot_li.iter().enumerate() {
    if avoid.has(idx) || !slot.can_dispatch(now_ms) {
      continue;
    }
    if wait_q.has_ahead_for(prio, idx, before) {
      continue;
    }
    let sc = slot.score();
    if best.is_none_or(|(_, b)| sc > b) {
      best = Some((idx, sc));
    }
  }
  best.map(|(idx, _)| idx)
}
