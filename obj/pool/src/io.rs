//! Immutable versioned EC object reads, CAS writes, tombstones, fencing, and range reads.

use std::time::{Duration, Instant};

use anydb_obj_ec::map_range;
use anydb_spi_obj::{
  Checksum, CodecKind, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;
use ihash::hash64;

use crate::{
  catalog::{
    EntryKind, PersistedObjEntry, decode_fence, fence_key, make_shard_key, obj_entry_key,
  },
  cluster::{DriveSnapshot, PoolCluster},
  error::{PoolErr, PoolResult},
  hedged::{HedgeDriveTask, HedgeOpts, read_quorum_hedged, read_with_timeout},
  types::{ObjLocator, PoolCodec, PoolState},
};

/// Options controlling conditional CAS placement for [`PoolCluster::put_ec_cas`].
#[derive(Debug, Clone)]
pub struct PutEcOpts<'a> {
  /// Orthogonal fencing, existence/version CAS, and compression metadata condition.
  pub cond: PutCond,
  /// Precomputed checksum verified before encoding or publishing.
  pub checksum: Checksum,
  /// Optional target storage tier label.
  pub tier: Option<&'a str>,
}

struct ReadTarget<B> {
  loc: ObjLocator,
  codec: PoolCodec,
  drive_li: DriveSnapshot<B>,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn load_latest_entry(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<PersistedObjEntry>> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    match meta.get(&ekey).await {
      Ok(raw) => Ok(Some(PersistedObjEntry::decode(&raw)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn load_latest_entry_with_meta_ver(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<(PersistedObjEntry, u64)>> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    let head = match meta.head(&ekey).await {
      Ok(h) => h,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(err) => return Err(err.into()),
    };
    let raw = match meta.get(&ekey).await {
      Ok(r) => r,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(err) => return Err(err.into()),
    };
    Ok(Some((PersistedObjEntry::decode(&raw)?, head.version)))
  }

  pub(crate) async fn load_persisted_fence(&self, scope: &str) -> PoolResult<Option<Epoch>> {
    let meta = self.state.borrow().meta_store.clone();
    let fkey = fence_key(scope)?;
    match meta.get(&fkey).await {
      Ok(raw) => Ok(Some(decode_fence(&raw)?)),
      Err(ObjErr::NotFound) => Ok(self.state.borrow().fence_map.get(scope).copied()),
      Err(err) => Err(err.into()),
    }
  }

  fn record_drive_ok(&self, endpoint: &str, started: Instant) {
    let now = Instant::now();
    let elapsed = now.saturating_duration_since(started);
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_ok(elapsed, now, &hcfg);
  }

  fn record_drive_err(&self, endpoint: &str) {
    let now = Instant::now();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_err(now, &hcfg);
  }

  fn record_drive_slow(&self, endpoint: &str) {
    let now = Instant::now();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_slow(now, &hcfg);
  }

  fn read_timings(&self) -> (Duration, Duration, Duration) {
    let cfg = &self.state.borrow().cfg;
    let hedge_delay = cfg.hedge_delay.unwrap_or(cfg.health.slow_threshold);
    (cfg.read_timeout, hedge_delay, cfg.health.slow_threshold)
  }

  async fn resolve_for_read(&self, key: &ObjKey) -> PoolResult<ReadTarget<B>> {
    let loc = match self.load_latest_entry(key).await? {
      Some(entry) if entry.kind == EntryKind::Live => entry.loc,
      Some(_) => return Err(PoolErr::Obj(ObjErr::NotFound)),
      None => return Err(PoolErr::Obj(ObjErr::NotFound)),
    };
    let (pool_idx, set_idx, codec, pstate) = {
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
      (pool_idx, set_idx, pool.codec.clone(), pool.state)
    };
    if pstate == PoolState::Decommissioned {
      return Err(PoolErr::PoolDecommissioned(loc.pool_id));
    }
    let drive_li = self.snapshot_drives_with_health(pool_idx, set_idx, Instant::now());
    Ok(ReadTarget {
      loc,
      codec,
      drive_li,
    })
  }

  /// Writes `data` using the cluster's default checksum algorithm into any active pool.
  pub async fn put_ec(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          cond,
          checksum,
          tier: None,
        },
      )
      .await
  }

  /// Writes `data` into an active pool matching `tier`.
  pub async fn put_ec_in_tier(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    tier: &str,
  ) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          cond,
          checksum,
          tier: Some(tier),
        },
      )
      .await
  }

  /// Verifies `expected` against `data` before encoding shards, writing drives, or publishing.
  pub async fn put_ec_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    expected: Checksum,
  ) -> PoolResult<ObjMeta> {
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          cond,
          checksum: expected,
          tier: None,
        },
      )
      .await
  }

  /// Writes immutable versioned shards and commits the catalog entry atomically on `meta_store`.
  pub async fn put_ec_cas(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
  ) -> PoolResult<ObjMeta> {
    let PutEcOpts {
      cond,
      checksum: expected,
      tier,
    } = opts;
    expected.verify(data)?;

    let epoch = if let Some(fence) = &cond.fence {
      if let Some(fenced) = self.load_persisted_fence(&fence.scope).await?
        && fence.epoch < fenced
      {
        return Err(PoolErr::Obj(ObjErr::StaleEpoch {
          expected: fenced,
          actual: fence.epoch,
        }));
      }
      fence.epoch
    } else {
      Epoch(0)
    };

    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let prev_logical_ver = existing
      .as_ref()
      .filter(|(e, _)| e.kind == EntryKind::Live)
      .map_or(0, |(e, _)| e.loc.version);
    let prev_any_ver = existing.as_ref().map_or(0, |(e, _)| e.loc.version);

    let ekey_match = match cond.match_cond {
      PutMatch::Overwrite => PutMatch::Overwrite,
      PutMatch::IfAbsent => match existing {
        Some((e, _)) if e.kind == EntryKind::Live => {
          return Err(PoolErr::Obj(ObjErr::AlreadyExists));
        }
        Some((_, meta_ver)) => PutMatch::IfVersion(meta_ver),
        None => PutMatch::IfAbsent,
      },
      PutMatch::IfVersion(want_ver) => {
        if prev_logical_ver != want_ver {
          return Err(PoolErr::VersionConflict {
            expected: want_ver,
            actual: prev_logical_ver,
          });
        }
        match existing {
          Some((_, meta_ver)) => PutMatch::IfVersion(meta_ver),
          None => PutMatch::IfAbsent,
        }
      }
    };

    let target = self.select_target(tier)?;
    let shard_li = target.codec.encode(data)?;
    let new_ver = {
      let mut st = self.state.borrow_mut();
      let allocated = prev_any_ver.max(st.next_ver.saturating_sub(1)).saturating_add(1);
      st.next_ver = allocated.saturating_add(1);
      allocated
    };

    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(cond.high_entropy_hint)
      .with_stream_class(cond.stream_class);
    let drive_li = self.snapshot_drives_with_health(target.pool_idx, target.set_idx, Instant::now());
    let mut ok_cnt = 0_usize;
    for (shard_idx, ((ep, drive_opt), shard_buf)) in
      drive_li.into_iter().zip(shard_li).enumerate()
    {
      let Some(drive) = drive_opt else {
        continue;
      };
      let shard_key = make_shard_key(target.pool_id, target.set_id, new_ver, key, shard_idx)?;
      let started = Instant::now();
      match drive.put(&shard_key, &shard_buf, shard_cond.clone()).await {
        Ok(_) => {
          self.record_drive_ok(&ep, started);
          ok_cnt += 1;
        }
        Err(_) => {
          self.record_drive_err(&ep);
        }
      }
    }

    let needed = target.codec.write_quorum();
    if ok_cnt < needed {
      return Err(PoolErr::WriteQuorumFailed {
        needed,
        succeeded: ok_cnt,
      });
    }

    let etag = hash64(data) ^ new_ver;
    let loc = ObjLocator {
      pool_id: target.pool_id,
      set_id: target.set_id,
      profile: target.codec.profile(),
      orig_len: data.len() as u64,
      etag,
      checksum: expected,
      epoch,
      version: new_ver,
      codec: cond.codec,
      high_entropy_hint: cond.high_entropy_hint,
      stream_class: cond.stream_class,
    };
    let entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc,
    };
    let encoded = entry.encode();
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    let pub_cond = PutCond {
      fence: cond.fence,
      match_cond: ekey_match,
      codec: cond.codec,
      high_entropy_hint: cond.high_entropy_hint,
      stream_class: cond.stream_class,
    };
    match meta.put(&ekey, &encoded, pub_cond).await {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        if let PutMatch::IfVersion(want_ver) = cond.match_cond {
          let actual = self
            .load_latest_entry(key)
            .await
            .ok()
            .flatten()
            .filter(|e| e.kind == EntryKind::Live)
            .map_or(1, |e| e.loc.version);
          return Err(PoolErr::VersionConflict {
            expected: want_ver,
            actual,
          });
        }
        return Err(PoolErr::Obj(ObjErr::AlreadyExists));
      }
      Err(ObjErr::VersionConflict { actual, .. }) => {
        if matches!(cond.match_cond, PutMatch::IfAbsent) {
          return Err(PoolErr::Obj(ObjErr::AlreadyExists));
        }
        if let PutMatch::IfVersion(want_ver) = cond.match_cond {
          let logical_actual = self
            .load_latest_entry(key)
            .await
            .ok()
            .flatten()
            .filter(|e| e.kind == EntryKind::Live)
            .map_or(actual, |e| e.loc.version);
          return Err(PoolErr::VersionConflict {
            expected: want_ver,
            actual: logical_actual,
          });
        }
        return Err(PoolErr::VersionConflict {
          expected: prev_logical_ver,
          actual,
        });
      }
      Err(err) => return Err(err.into()),
    }
    self
      .state
      .borrow_mut()
      .locator_map
      .insert(key.as_str().into(), loc);

    Ok(ObjMeta {
      key: key.clone(),
      size_byte: loc.orig_len,
      etag,
      checksum: expected,
      epoch,
      version: new_ver,
      codec: loc.codec,
      high_entropy_hint: loc.high_entropy_hint,
      stream_class: loc.stream_class,
    })
  }

  /// Reads the latest committed locator for `key` directly from the persistent catalog.
  pub async fn locator_async(&self, key: &ObjKey) -> PoolResult<Option<ObjLocator>> {
    Ok(match self.load_latest_entry(key).await? {
      Some(entry) if entry.kind == EntryKind::Live => Some(entry.loc),
      _ => None,
    })
  }

  /// Reads metadata for the latest committed version of `key`.
  pub async fn head_ec(&self, key: &ObjKey) -> PoolResult<ObjMeta> {
    let loc = self
      .locator_async(key)
      .await?
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    Ok(ObjMeta {
      key: key.clone(),
      size_byte: loc.orig_len,
      etag: loc.etag,
      checksum: loc.checksum,
      epoch: loc.epoch,
      version: loc.version,
      codec: loc.codec,
      high_entropy_hint: loc.high_entropy_hint,
      stream_class: loc.stream_class,
    })
  }

  /// Reads an entire object pinned to its committed version, reconstructing missing shards.
  pub async fn get_ec(&self, key: &ObjKey) -> PoolResult<Vec<u8>> {
    let (_, data) = self.get_ec_versioned(key).await?;
    Ok(data)
  }

  /// Reads an entire object returning both its pinned [`ObjLocator`] and verified payload.
  pub async fn get_ec_versioned(&self, key: &ObjKey) -> PoolResult<(ObjLocator, Vec<u8>)> {
    let target = self.resolve_for_read(key).await?;
    let total_slots = target.drive_li.len();
    let quorum = usize::from(target.codec.profile().data_cnt);
    let (read_timeout, hedge_delay, slow_threshold) = self.read_timings();

    let mut tasks = Vec::with_capacity(total_slots);
    for (shard_idx, (ep, drive_opt)) in target.drive_li.iter().enumerate() {
      let Some(drive) = drive_opt else {
        continue;
      };
      let shard_key = make_shard_key(
        target.loc.pool_id,
        target.loc.set_id,
        target.loc.version,
        key,
        shard_idx,
      )?;
      let ep_clone = ep.clone();
      let drive_ref = drive;
      tasks.push(HedgeDriveTask {
        shard_idx,
        endpoint: ep_clone,
        make_fut: Box::new(move || Box::pin(async move { drive_ref.get(&shard_key).await })),
      });
    }

    let mut shard_li = read_quorum_hedged(
      HedgeOpts {
        quorum,
        total_slots,
        read_timeout,
        hedge_delay,
        slow_threshold,
      },
      tasks,
      |ep, started| self.record_drive_ok(ep, started),
      |ep| self.record_drive_slow(ep),
      |ep| self.record_drive_err(ep),
    )
    .await;
    let out = target
      .codec
      .reconstruct(&mut shard_li, target.loc.orig_len as usize)?;
    target.loc.checksum.verify(&out)?;
    Ok((target.loc, out))
  }

  /// Reads an exact byte slice `[off, off + len)` pinned to the committed version.
  pub async fn range_read_ec(&self, key: &ObjKey, range: RangeSpec) -> PoolResult<Vec<u8>> {
    let ReadTarget {
      loc,
      codec,
      drive_li,
    } = self.resolve_for_read(key).await?;
    let _ = range.resolve(loc.orig_len)?;
    let (read_timeout, hedge_delay, slow_threshold) = self.read_timings();

    if let PoolCodec::Direct { .. } = codec {
      let Some((ep, Some(drive))) = drive_li.first() else {
        return Err(PoolErr::Obj(ObjErr::Backend("single drive unavailable".into())));
      };
      let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, 0)?;
      let started = Instant::now();
      return match read_with_timeout(read_timeout, drive.range_read(&shard_key, range)).await {
        Ok(buf) => {
          self.record_drive_ok(ep, started);
          Ok(buf)
        }
        Err(err) => {
          self.record_drive_err(ep);
          Err(err.into())
        }
      };
    }

    let profile = codec.profile();
    let plan_li = map_range(&profile, loc.orig_len, range)?;
    let unit = profile.shard_stripe_byte();
    let quorum = usize::from(profile.data_cnt);
    let avail_drives = drive_li.iter().filter(|(_, d)| d.is_some()).count();
    let slice_timeout = if avail_drives > quorum && !hedge_delay.is_zero() {
      hedge_delay.min(read_timeout)
    } else {
      read_timeout
    };
    let mut out = vec![0_u8; range.len as usize];

    for plan in plan_li {
      let mut slice_tasks = Vec::with_capacity(plan.slice_li.len());
      let mut slice_complete = true;
      for slice in &plan.slice_li {
        let Some((ep, Some(drive))) = drive_li.get(slice.shard_idx) else {
          slice_complete = false;
          break;
        };
        let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, slice.shard_idx)?;
        let req = RangeSpec {
          off: slice.shard_off,
          len: slice.len as u32,
        };
        let expected_len = slice.len;
        let drive_ref = drive;
        slice_tasks.push(HedgeDriveTask {
          shard_idx: slice.shard_idx,
          endpoint: ep.clone(),
          make_fut: Box::new(move || {
            Box::pin(async move {
              let chunk = drive_ref.range_read(&shard_key, req).await?;
              if chunk.len() != expected_len {
                return Err(ObjErr::Backend("short shard slice read".into()));
              }
              Ok(chunk)
            })
          }),
        });
      }

      let mut failed_shards = vec![false; drive_li.len()];
      if slice_complete {
        let slice_res = read_quorum_hedged(
          HedgeOpts {
            quorum: plan.slice_li.len(),
            total_slots: drive_li.len(),
            read_timeout: slice_timeout,
            hedge_delay: Duration::ZERO,
            slow_threshold,
          },
          slice_tasks,
          |ep, started| self.record_drive_ok(ep, started),
          |ep| self.record_drive_slow(ep),
          |ep| self.record_drive_err(ep),
        )
        .await;
        for slice in &plan.slice_li {
          if let Some(chunk) = &slice_res[slice.shard_idx] {
            out[slice.out_off..slice.out_off + slice.len].copy_from_slice(chunk);
          } else {
            failed_shards[slice.shard_idx] = true;
            slice_complete = false;
          }
        }
      }

      if !slice_complete {
        let stripe_req = RangeSpec {
          off: plan.stripe_idx * (unit as u64),
          len: unit as u32,
        };
        let mut stripe_tasks = Vec::with_capacity(drive_li.len());
        // Schedule non-stalled data and parity drives ahead of drives that failed in the slice phase.
        for prioritize_failed in [false, true] {
          for (shard_idx, (ep, drive_opt)) in drive_li.iter().enumerate() {
            if failed_shards[shard_idx] != prioritize_failed {
              continue;
            }
            let Some(drive) = drive_opt else {
              continue;
            };
            let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, shard_idx)?;
            let drive_ref = drive;
            stripe_tasks.push(HedgeDriveTask {
              shard_idx,
              endpoint: ep.clone(),
              make_fut: Box::new(move || {
                Box::pin(async move {
                  let chunk = drive_ref.range_read(&shard_key, stripe_req).await?;
                  if chunk.len() != unit {
                    return Err(ObjErr::Backend("short stripe read".into()));
                  }
                  Ok(chunk)
                })
              }),
            });
          }
        }
        let mut stripe_shards = read_quorum_hedged(
          HedgeOpts {
            quorum,
            total_slots: drive_li.len(),
            read_timeout,
            hedge_delay,
            slow_threshold,
          },
          stripe_tasks,
          |ep, started| self.record_drive_ok(ep, started),
          |ep| self.record_drive_slow(ep),
          |ep| self.record_drive_err(ep),
        )
        .await;
        let stripe_len = (profile.stripe_byte as usize).min(
          loc
            .orig_len
            .saturating_sub(plan.stripe_idx * u64::from(profile.stripe_byte)) as usize,
        );
        let rebuilt = codec.reconstruct(&mut stripe_shards, stripe_len)?;
        for slice in &plan.slice_li {
          let inner_off = (slice.shard_off - plan.stripe_idx * (unit as u64)) as usize;
          let src_start = slice.shard_idx * unit + inner_off;
          out[slice.out_off..slice.out_off + slice.len]
            .copy_from_slice(&rebuilt[src_start..src_start + slice.len]);
        }
      }
    }

    Ok(out)
  }
}
