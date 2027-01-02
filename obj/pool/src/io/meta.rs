//! Catalog entry loads, drive health recording, and read target resolution.

use std::time::Duration;

use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use hio_exec::now_instant;

use crate::{
  catalog::{EntryKind, PersistedObjEntry, obj_entry_key},
  cluster::{DriveSnapshot, PoolCluster},
  error::{PoolErr, PoolResult},
  health::DriveHealth,
  hedged::{
    DEFAULT_WRITE_TAIL_HARD_TIMEOUT, HedgeCandidate, HedgeOpts, MAX_WRITE_TAIL_HARD_TIMEOUT,
    resolve_hedge_delay_from_p95, resolve_range_p95_hedge, resolve_write_tail_from_p95,
  },
  io::ReadTarget,
  types::{ChunkMeta, ObjLocator, PoolCodec, PoolState},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn load_latest_entry_by_ekey(
    &self,
    ekey: &ObjKey,
  ) -> PoolResult<Option<PersistedObjEntry>> {
    let meta = self.state.borrow().meta_store.clone();
    match meta.get(ekey).await {
      Ok(obj) => Ok(Some(PersistedObjEntry::decode(&obj.data)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn load_latest_entry(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<PersistedObjEntry>> {
    let ekey = obj_entry_key(key)?;
    self.load_latest_entry_by_ekey(&ekey).await
  }

  pub(crate) async fn load_latest_raw_entry(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<(PersistedObjEntry, Vec<u8>)>> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    match meta.get(&ekey).await {
      Ok(obj) => {
        let entry = PersistedObjEntry::decode(&obj.data)?;
        Ok(Some((entry, obj.data)))
      }
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn load_latest_entry_with_meta_ver_by_ekey(
    &self,
    ekey: &ObjKey,
  ) -> PoolResult<Option<(PersistedObjEntry, u64)>> {
    let meta = self.state.borrow().meta_store.clone();
    match meta.get(ekey).await {
      Ok(obj) => Ok(Some((
        PersistedObjEntry::decode(&obj.data)?,
        obj.meta.version,
      ))),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn load_latest_entry_with_meta_ver(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<(PersistedObjEntry, u64)>> {
    let ekey = obj_entry_key(key)?;
    self.load_latest_entry_with_meta_ver_by_ekey(&ekey).await
  }

  pub(crate) fn record_drive_ok(&self, endpoint: &str, elapsed: Duration) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    let recovered = st
      .health_map
      .entry(endpoint.into())
      .or_default()
      .record_ok(elapsed, now, &hcfg);
    if recovered {
      st.repair_queue.notify_sweep();
    }
  }

  pub(crate) fn record_drive_err(&self, endpoint: &str) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_err(now, &hcfg);
  }

  pub(crate) fn record_drive_corrupt(&self, endpoint: &str) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_corrupt(now, &hcfg);
  }

  pub(crate) fn record_drive_slow(&self, endpoint: &str) {
    let now = now_instant();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_slow(now, &hcfg);
  }

  pub(crate) fn read_timings(&self) -> (Duration, Duration, Duration) {
    let cfg = &self.state.borrow().cfg;
    let hedge_delay = cfg.hedge_delay.unwrap_or(cfg.health.slow_threshold);
    (cfg.read_timeout, hedge_delay, cfg.health.slow_threshold)
  }

  fn collect_healthy_p95s<'a>(&self, endpoints: impl Iterator<Item = &'a str>) -> Vec<u64> {
    let st = self.state.borrow();
    let mut p95_li = Vec::new();
    for ep in endpoints {
      if let Some(tracker) = st.health_map.get(ep)
        && tracker.health() == DriveHealth::Healthy
        && let Some(p95) = tracker.p95_ns()
      {
        p95_li.push(p95);
      }
    }
    p95_li
  }

  pub(crate) fn resolve_candidate_hedge_delay<C>(
    &self,
    opts: HedgeOpts,
    candidates: &[HedgeCandidate<'_, C>],
  ) -> Duration {
    if opts.hedge_delay.is_zero() {
      return Duration::ZERO;
    }
    let mut p95_li = self.collect_healthy_p95s(candidates.iter().map(|c| c.endpoint));
    resolve_hedge_delay_from_p95(&mut p95_li, opts.hedge_delay, opts.slow_threshold)
  }

  pub(crate) fn resolve_range_hedge_delay(
    &self,
    drive_li: &DriveSnapshot<B>,
    hedge_delay: Duration,
  ) -> Duration {
    if hedge_delay.is_zero() {
      return Duration::ZERO;
    }
    let mut p95_li = self.collect_healthy_p95s(
      drive_li
        .iter()
        .filter_map(|(ep, d)| d.is_some().then_some(ep.as_ref())),
    );
    resolve_range_p95_hedge(&mut p95_li, hedge_delay)
  }

  pub(crate) fn write_tail_hard_timeout(&self) -> Duration {
    let rt = self.state.borrow().cfg.read_timeout;
    if rt.is_zero() {
      DEFAULT_WRITE_TAIL_HARD_TIMEOUT
    } else {
      rt.min(MAX_WRITE_TAIL_HARD_TIMEOUT)
    }
  }

  pub(crate) fn adaptive_write_tail_window(&self, drive_li: &DriveSnapshot<B>) -> Duration {
    let mut p95_li = self.collect_healthy_p95s(
      drive_li
        .iter()
        .filter_map(|(ep, d)| d.is_some().then_some(ep.as_ref())),
    );
    resolve_write_tail_from_p95(&mut p95_li, self.write_tail_hard_timeout())
  }

  pub(crate) async fn resolve_for_read(&self, key: &ObjKey) -> PoolResult<ReadTarget<B>> {
    let entry = match self.load_latest_entry(key).await? {
      Some(entry) if entry.kind == EntryKind::Live => entry,
      Some(_) | None => return Err(PoolErr::Obj(ObjErr::NotFound)),
    };
    self.resolve_entry_to_read_target(entry).await
  }

  pub(crate) async fn resolve_entry_to_read_target(
    &self,
    entry: PersistedObjEntry,
  ) -> PoolResult<ReadTarget<B>> {
    match self.lookup_pool_for_locator(entry.loc) {
      Ok(resolved) => self.assemble_read_target(entry, resolved),
      Err(PoolErr::UnknownPool(pool_id)) => {
        if self.sync_persisted_topo_if_configured().await?.is_some() {
          let resolved = self.lookup_pool_for_locator(entry.loc)?;
          return self.assemble_read_target(entry, resolved);
        }
        Err(PoolErr::UnknownPool(pool_id))
      }
      Err(err) => Err(err),
    }
  }

  fn lookup_pool_for_locator(&self, loc: ObjLocator) -> PoolResult<(usize, usize, PoolCodec)> {
    let st = self.state.borrow();
    let pool_idx = *st
      .pool_idx_map
      .get(&loc.pool_id)
      .ok_or(PoolErr::UnknownPool(loc.pool_id))?;
    let pool = &st.pool_li[pool_idx];
    let set_idx = *pool
      .set_idx_map
      .get(&loc.set_id)
      .ok_or(PoolErr::UnknownPool(loc.pool_id))?;
    if pool.state == PoolState::Decommissioned {
      return Err(PoolErr::PoolDecommissioned(loc.pool_id));
    }
    Ok((pool_idx, set_idx, pool.codec.clone()))
  }

  fn assemble_read_target(
    &self,
    entry: PersistedObjEntry,
    (pool_idx, set_idx, codec): (usize, usize, PoolCodec),
  ) -> PoolResult<ReadTarget<B>> {
    let loc = entry.loc;
    let quorum = usize::from(codec.profile().data_cnt);
    let (drive_li, fallback_li) =
      self.snapshot_drives_for_read(pool_idx, set_idx, now_instant(), quorum);
    let chunks = if entry.inline_data.is_some() {
      Vec::new()
    } else if entry.chunks.is_empty() {
      let orig_len = u32::try_from(loc.orig_len).map_err(|_| {
        PoolErr::Obj(ObjErr::Corrupt {
          expected: u32::MAX,
          actual: 0,
        })
      })?;
      vec![ChunkMeta {
        raw_len: orig_len,
        stored_len: orig_len,
        stored_crc32c: loc.checksum.value,
        codec: loc.codec,
        high_entropy_hint: loc.high_entropy_hint,
        tier_id: 0,
        dict_id: 0,
      }]
    } else {
      entry.chunks
    };
    Ok(ReadTarget {
      loc,
      chunks,
      inline_data: entry.inline_data,
      codec,
      drive_li,
      fallback_li,
    })
  }
}
