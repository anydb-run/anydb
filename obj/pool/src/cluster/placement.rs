//! Capacity-, health-, and P95-latency-aware write and relocation placement across pools and sets.

use std::time::Instant;

use anydb_spi_type::{PoolId, SetId};
use hio_exec::now_instant;

use super::{ClusterState, PoolCluster, WriteTarget};
use crate::{
  error::{PoolErr, PoolResult},
  health::DriveHealth,
  types::PoolState,
};

const SCORE_SCALE: u64 = 10_000;

impl<B, M> ClusterState<B, M> {
  pub(crate) fn score_erasure_set(&self, pool_idx: usize, set_idx: usize, now: Instant) -> u64 {
    let pool = &self.pool_li[pool_idx];
    let set = &pool.set_li[set_idx];
    if set.drive_li.is_empty() {
      return 0;
    }

    let hcfg = self.cfg.health;
    let total_drives = set.drive_li.len() as u64;
    let mut reachable_drives = 0_usize;
    let mut health_sum = 0_u64;
    let mut p95_sum_ns = 0_u128;
    let mut p95_cnt = 0_u64;
    let mut cap_total = 0_u128;
    let mut cap_avail = 0_u128;

    for drv in &set.drive_li {
      if !drv.online {
        continue;
      }
      let tracker = self.health_map.get(drv.endpoint.as_ref());
      let open = tracker.is_some_and(|t| t.is_circuit_open(now, &hcfg));
      if open {
        continue;
      }
      reachable_drives += 1;
      let drv_health = tracker.map_or(DriveHealth::Healthy, |t| t.health());
      health_sum += match drv_health {
        DriveHealth::Healthy => SCORE_SCALE,
        DriveHealth::Returning => 6_000,
        DriveHealth::Suspect => 4_000,
        DriveHealth::CircuitOpen => 0,
      };
      if let Some(p95) = tracker.and_then(|t| t.p95_ns()) {
        p95_sum_ns += u128::from(p95);
        p95_cnt += 1;
      }
      if let Some(&(total, avail)) = self.drive_cap_map.get(drv.endpoint.as_ref())
        && total > 0
      {
        cap_total += u128::from(total);
        cap_avail += u128::from(avail.min(total));
      }
    }

    let needed = usize::from(pool.codec.profile().data_cnt);
    if reachable_drives < needed {
      return 1;
    }
    let health_bps = (health_sum / total_drives).clamp(1, SCORE_SCALE);
    let cap_bps = match cap_avail
      .saturating_mul(u128::from(SCORE_SCALE))
      .checked_div(cap_total)
    {
      Some(v) => v.clamp(1, u128::from(SCORE_SCALE)) as u64,
      None => SCORE_SCALE,
    };
    let lat_bps = match p95_sum_ns.checked_div(u128::from(p95_cnt)) {
      Some(avg_ns) => {
        let avg_ms = (avg_ns / 1_000_000) as u64;
        (SCORE_SCALE * 10 / (10 + avg_ms)).clamp(1_000, SCORE_SCALE)
      }
      None => SCORE_SCALE,
    };
    ((health_bps * cap_bps / SCORE_SCALE) * lat_bps / SCORE_SCALE).max(1)
  }

  fn pick_weighted_set_idx(&mut self, pool_idx: usize, now: Instant) -> Option<(usize, SetId)> {
    let set_cnt = self.pool_li[pool_idx].set_li.len();
    if set_cnt == 0 {
      return None;
    }
    let mut scores = Vec::with_capacity(set_cnt);
    let mut total_score = 0_i128;
    for set_idx in 0..set_cnt {
      let s = i128::from(self.score_erasure_set(pool_idx, set_idx, now).max(1));
      scores.push(s);
      total_score += s;
    }
    let pool = &mut self.pool_li[pool_idx];
    let mut best_idx = 0_usize;
    let mut best_cur = i128::MIN;
    for (idx, &w) in scores.iter().enumerate() {
      let slot = &mut pool.set_swrr_weights[idx];
      *slot = (*slot).clamp(-total_score, total_score).saturating_add(w);
      if *slot > best_cur {
        best_cur = *slot;
        best_idx = idx;
      }
    }
    pool.set_swrr_weights[best_idx] -= total_score;
    Some((best_idx, pool.set_li[best_idx].set_id))
  }

  fn score_pool(&self, pool_idx: usize, now: Instant) -> u64 {
    let pool = &self.pool_li[pool_idx];
    if pool.set_li.is_empty() {
      return 0;
    }
    let mut sum = 0_u64;
    for set_idx in 0..pool.set_li.len() {
      sum = sum.saturating_add(self.score_erasure_set(pool_idx, set_idx, now));
    }
    let avg_set_score = (sum / pool.set_li.len() as u64).max(1);
    u64::from(pool.weight).saturating_mul(avg_set_score).max(1)
  }
}

impl<B, M> PoolCluster<B, M> {
  /// Updates known capacity `(total_bytes, avail_bytes)` for `endpoint` to guide placement.
  pub fn set_drive_capacity(&self, endpoint: &str, total_bytes: u64, avail_bytes: u64) {
    self
      .state
      .borrow_mut()
      .drive_cap_map
      .insert(endpoint.into(), (total_bytes, avail_bytes));
  }

  pub(crate) fn select_target(&self, tier: Option<&str>) -> PoolResult<WriteTarget> {
    let mut state = self.state.borrow_mut();
    if state.pool_li.is_empty() {
      return Err(PoolErr::NoActivePool);
    }
    let now = now_instant();
    let mut cands = Vec::new();
    let mut total_weight = 0_u64;
    for (idx, pool) in state.pool_li.iter().enumerate() {
      if pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      if let Some(want) = tier
        && pool.tier.as_ref() != want
      {
        continue;
      }
      let w = state.score_pool(idx, now);
      if w > 0 {
        cands.push((idx, w));
        total_weight = total_weight.saturating_add(w);
      }
    }
    if total_weight == 0 {
      return if let Some(want) = tier {
        Err(PoolErr::NoMatchingTier(want.into()))
      } else {
        Err(PoolErr::NoWritablePool)
      };
    }

    let total_i128 = i128::from(total_weight);
    let mut chosen_pool_idx = cands[0].0;
    let mut best_cur = i128::MIN;
    for &(idx, w) in &cands {
      let slot = &mut state.pool_li[idx].swrr_weight;
      *slot = (*slot)
        .clamp(-total_i128, total_i128)
        .saturating_add(i128::from(w));
      if *slot > best_cur {
        best_cur = *slot;
        chosen_pool_idx = idx;
      }
    }
    state.pool_li[chosen_pool_idx].swrr_weight -= total_i128;
    let (set_idx, set_id) = state
      .pick_weighted_set_idx(chosen_pool_idx, now)
      .ok_or(PoolErr::EmptyConfig)?;
    let pool = &state.pool_li[chosen_pool_idx];
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id,
      codec: pool.codec.clone(),
      pool_idx: chosen_pool_idx,
      set_idx,
    })
  }

  pub(super) fn select_target_in_pool(&self, pool_id: PoolId) -> PoolResult<WriteTarget> {
    let mut st = self.state.borrow_mut();
    let pool_idx = *st
      .pool_idx_map
      .get(&pool_id)
      .ok_or(PoolErr::UnknownPool(pool_id))?;
    let pool = &st.pool_li[pool_idx];
    if pool.state == PoolState::Decommissioned {
      return Err(PoolErr::PoolDecommissioned(pool_id));
    }
    if pool.state != PoolState::Active || pool.weight == 0 {
      return Err(PoolErr::NoWritablePool);
    }
    let now = now_instant();
    let (set_idx, set_id) = st
      .pick_weighted_set_idx(pool_idx, now)
      .ok_or(PoolErr::EmptyConfig)?;
    let pool = &st.pool_li[pool_idx];
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id,
      codec: pool.codec.clone(),
      pool_idx,
      set_idx,
    })
  }

  pub(super) fn select_relocate_target(
    &self,
    exclude_pool_id: PoolId,
    preferred_pool_id: Option<PoolId>,
  ) -> PoolResult<WriteTarget> {
    if let Some(pref) = preferred_pool_id
      && pref != exclude_pool_id
    {
      return self.select_target_in_pool(pref);
    }
    let mut st = self.state.borrow_mut();
    let now = now_instant();
    let mut cands = Vec::new();
    let mut total_weight = 0_u64;
    for (idx, pool) in st.pool_li.iter().enumerate() {
      if pool.pool_id == exclude_pool_id || pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      let w = st.score_pool(idx, now);
      if w > 0 {
        cands.push((idx, w));
        total_weight = total_weight.saturating_add(w);
      }
    }
    if total_weight == 0 {
      return Err(PoolErr::NoWritablePool);
    }
    let total_i128 = i128::from(total_weight);
    let mut chosen_idx = cands[0].0;
    let mut best_cur = i128::MIN;
    for &(idx, w) in &cands {
      let slot = &mut st.pool_li[idx].swrr_weight;
      *slot = (*slot)
        .clamp(-total_i128, total_i128)
        .saturating_add(i128::from(w));
      if *slot > best_cur {
        best_cur = *slot;
        chosen_idx = idx;
      }
    }
    st.pool_li[chosen_idx].swrr_weight -= total_i128;
    let (set_idx, set_id) = st
      .pick_weighted_set_idx(chosen_idx, now)
      .ok_or(PoolErr::EmptyConfig)?;
    let pool = &st.pool_li[chosen_idx];
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id,
      codec: pool.codec.clone(),
      pool_idx: chosen_idx,
      set_idx,
    })
  }
}
