//! Immutable versioned EC object reads, CAS writes, tombstones, fencing, and range reads.

use std::time::Instant;

use anydb_spi_obj::{
  Checksum, Epoch, ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutMode, RangeSpec,
};
use anydb_obj_ec::map_range;
use ihash::hash64;

use crate::{
  catalog::{
    EntryKind, OBJ_ENTRY_PREFIX, PersistedObjEntry, decode_fence, encode_fence, fence_key,
    make_shard_key, obj_cas_key, obj_entry_key,
  },
  cluster::{DriveSnapshot, PoolCluster},
  error::{PoolErr, PoolResult},
  types::{ObjLocator, PoolCodec, PoolState},
};

/// Options controlling conditional CAS placement for [`PoolCluster::put_ec_cas`].
#[derive(Debug, Clone)]
pub struct PutEcOpts<'a> {
  /// Write precondition (`Overwrite`, `IfAbsent`, or `Fence`).
  pub mode: PutMode,
  /// Precomputed checksum verified before encoding or publishing.
  pub checksum: Checksum,
  /// Optional exact version required before committing this write.
  pub expected_version: Option<u64>,
  /// Optional target storage tier label.
  pub tier: Option<&'a str>,
}

struct ReadTarget<B> {
  loc: ObjLocator,
  codec: PoolCodec,
  drive_li: DriveSnapshot<B>,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  async fn load_latest_entry(&self, key: &ObjKey) -> PoolResult<Option<PersistedObjEntry>> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    match meta.get(&ekey).await {
      Ok(raw) => Ok(Some(PersistedObjEntry::decode(&raw)?)),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  async fn load_persisted_fence(&self, scope: &str) -> PoolResult<Option<Epoch>> {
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
  pub async fn put_ec(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          mode,
          checksum,
          expected_version: None,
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
    mode: PutMode,
    tier: &str,
  ) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          mode,
          checksum,
          expected_version: None,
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
    mode: PutMode,
    expected: Checksum,
  ) -> PoolResult<ObjMeta> {
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          mode,
          checksum: expected,
          expected_version: None,
          tier: None,
        },
      )
      .await
  }

  /// Writes immutable versioned shards and commits the catalog entry via exact version CAS.
  pub async fn put_ec_cas(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
  ) -> PoolResult<ObjMeta> {
    let PutEcOpts {
      mode,
      checksum: expected,
      expected_version,
      tier,
    } = opts;
    expected.verify(data)?;
    let existing = self.load_latest_entry(key).await?;
    let prev_ver = existing.map_or(0, |e| e.loc.version);

    let epoch = match &mode {
      PutMode::Overwrite => Epoch(0),
      PutMode::IfAbsent => {
        if existing.is_some_and(|e| e.kind == EntryKind::Live) {
          return Err(PoolErr::Obj(ObjErr::AlreadyExists));
        }
        Epoch(0)
      }
      PutMode::Fence { scope, epoch } => {
        if let Some(fenced) = self.load_persisted_fence(scope).await?
          && *epoch < fenced
        {
          return Err(PoolErr::Obj(ObjErr::StaleEpoch {
            expected: fenced,
            actual: *epoch,
          }));
        }
        *epoch
      }
    };
    if let Some(want_ver) = expected_version
      && prev_ver != want_ver
    {
      return Err(PoolErr::VersionConflict {
        expected: want_ver,
        actual: prev_ver,
      });
    }

    let target = self.select_target(tier)?;
    let shard_li = target.codec.encode(data)?;
    let new_ver = {
      let mut st = self.state.borrow_mut();
      let allocated = prev_ver.max(st.next_ver.saturating_sub(1)).saturating_add(1);
      st.next_ver = allocated.saturating_add(1);
      allocated
    };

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
      match drive.put(&shard_key, &shard_buf, PutMode::IfAbsent).await {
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
    };
    let entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc,
    };
    let encoded = entry.encode();
    let meta = self.state.borrow().meta_store.clone();
    let cas_key = obj_cas_key(key, new_ver)?;
    match meta.put(&cas_key, &encoded, PutMode::IfAbsent).await {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        return Err(PoolErr::VersionConflict {
          expected: prev_ver,
          actual: new_ver,
        });
      }
      Err(err) => return Err(err.into()),
    }
    let ekey = obj_entry_key(key)?;
    let pub_mode = match mode {
      PutMode::Fence { scope, epoch } => PutMode::Fence { scope, epoch },
      PutMode::Overwrite | PutMode::IfAbsent => PutMode::Overwrite,
    };
    meta.put(&ekey, &encoded, pub_mode).await?;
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
    let mut shard_li = Vec::with_capacity(target.drive_li.len());
    for (shard_idx, (ep, drive_opt)) in target.drive_li.into_iter().enumerate() {
      let Some(drive) = drive_opt else {
        shard_li.push(None);
        continue;
      };
      let shard_key = make_shard_key(
        target.loc.pool_id,
        target.loc.set_id,
        target.loc.version,
        key,
        shard_idx,
      )?;
      let started = Instant::now();
      match drive.get(&shard_key).await {
        Ok(buf) => {
          self.record_drive_ok(&ep, started);
          shard_li.push(Some(buf));
        }
        Err(_) => {
          self.record_drive_err(&ep);
          shard_li.push(None);
        }
      }
    }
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

    if let PoolCodec::Direct { .. } = codec {
      let Some((ep, Some(drive))) = drive_li.first() else {
        return Err(PoolErr::Obj(ObjErr::Backend("single drive unavailable".into())));
      };
      let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, 0)?;
      let started = Instant::now();
      return match drive.range_read(&shard_key, range).await {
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
    let mut out = vec![0_u8; range.len as usize];

    for plan in plan_li {
      let mut missing_stripe = false;
      for slice in &plan.slice_li {
        let Some((ep, Some(drive))) = drive_li.get(slice.shard_idx) else {
          missing_stripe = true;
          break;
        };
        let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, slice.shard_idx)?;
        let req = RangeSpec {
          off: slice.shard_off,
          len: slice.len as u32,
        };
        let started = Instant::now();
        match drive.range_read(&shard_key, req).await {
          Ok(chunk) if chunk.len() == slice.len => {
            self.record_drive_ok(ep, started);
            out[slice.out_off..slice.out_off + slice.len].copy_from_slice(&chunk);
          }
          _ => {
            self.record_drive_err(ep);
            missing_stripe = true;
            break;
          }
        }
      }

      if missing_stripe {
        let mut stripe_shards = Vec::with_capacity(drive_li.len());
        let stripe_req = RangeSpec {
          off: plan.stripe_idx * (unit as u64),
          len: unit as u32,
        };
        for (shard_idx, (ep, drive_opt)) in drive_li.iter().enumerate() {
          let Some(drive) = drive_opt else {
            stripe_shards.push(None);
            continue;
          };
          let shard_key = make_shard_key(loc.pool_id, loc.set_id, loc.version, key, shard_idx)?;
          let started = Instant::now();
          match drive.range_read(&shard_key, stripe_req).await {
            Ok(chunk) if chunk.len() == unit => {
              self.record_drive_ok(ep, started);
              stripe_shards.push(Some(chunk));
            }
            _ => {
              self.record_drive_err(ep);
              stripe_shards.push(None);
            }
          }
        }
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

  /// Publishes a durable tombstone for `key`, optionally guarded by an exact version.
  pub async fn delete_ec_if_version(
    &self,
    key: &ObjKey,
    expected_version: Option<u64>,
  ) -> PoolResult<bool> {
    let Some(existing) = self.load_latest_entry(key).await? else {
      return Ok(false);
    };
    if let Some(want_ver) = expected_version
      && existing.loc.version != want_ver
    {
      return Err(PoolErr::VersionConflict {
        expected: want_ver,
        actual: existing.loc.version,
      });
    }
    if existing.kind == EntryKind::Tombstone {
      return Ok(false);
    }
    let new_ver = {
      let mut st = self.state.borrow_mut();
      let allocated = existing
        .loc
        .version
        .max(st.next_ver.saturating_sub(1))
        .saturating_add(1);
      st.next_ver = allocated.saturating_add(1);
      allocated
    };
    let mut tomb_loc = existing.loc;
    tomb_loc.version = new_ver;
    tomb_loc.orig_len = 0;
    let encoded = PersistedObjEntry {
      kind: EntryKind::Tombstone,
      loc: tomb_loc,
    }
    .encode();
    let meta = self.state.borrow().meta_store.clone();
    let cas_key = obj_cas_key(key, new_ver)?;
    match meta.put(&cas_key, &encoded, PutMode::IfAbsent).await {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        return Err(PoolErr::VersionConflict {
          expected: existing.loc.version,
          actual: new_ver,
        });
      }
      Err(err) => return Err(err.into()),
    }
    meta.put(&obj_entry_key(key)?, &encoded, PutMode::Overwrite)
      .await?;
    self.state.borrow_mut().locator_map.remove(key.as_str());
    Ok(true)
  }

  /// Publishes a durable tombstone for `key`.
  pub async fn delete_ec(&self, key: &ObjKey) -> PoolResult<bool> {
    self.delete_ec_if_version(key, None).await
  }

  /// Advances the fencing epoch strictly monotonically in memory.
  pub fn fence_epoch(&self, scope: &str, epoch: Epoch) -> PoolResult<Epoch> {
    let mut state = self.state.borrow_mut();
    if let Some(&cur) = state.fence_map.get(scope)
      && epoch <= cur
    {
      return Err(PoolErr::Obj(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      }));
    }
    state.fence_map.insert(scope.into(), epoch);
    Ok(epoch)
  }

  /// Advances and persists the fencing epoch strictly monotonically in `meta_store`.
  pub async fn fence_epoch_async(&self, scope: &str, epoch: Epoch) -> PoolResult<Epoch> {
    if let Some(cur) = self.load_persisted_fence(scope).await?
      && epoch <= cur
    {
      return Err(PoolErr::Obj(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      }));
    }
    let meta = self.state.borrow().meta_store.clone();
    meta.fence_epoch(scope, epoch).await?;
    meta.put(&fence_key(scope)?, &encode_fence(epoch), PutMode::Overwrite)
      .await?;
    self.state.borrow_mut().fence_map.insert(scope.into(), epoch);
    Ok(epoch)
  }

  /// Lists live objects matching `req.prefix` strictly after `req.start_after` in key order.
  pub async fn list_page_ec(&self, req: &ListPageReq) -> PoolResult<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    let meta = self.state.borrow().meta_store.clone();
    let meta_prefix: Box<str> = format!("{OBJ_ENTRY_PREFIX}{}", req.prefix).into();
    let mut cursor = req
      .start_after
      .as_ref()
      .map(|c| ListCursor::new(format!("{OBJ_ENTRY_PREFIX}{}", c.as_str())));
    let want = req.limit.saturating_add(1);
    let fetch_limit = want.min(256);
    let mut item_li = Vec::with_capacity(fetch_limit);

    while item_li.len() < want {
      let page = meta
        .list_page(&ListPageReq {
          prefix: meta_prefix.clone(),
          start_after: cursor,
          limit: fetch_limit,
        })
        .await?;
      for meta_item in page.item_li {
        let Some(logical) = meta_item.key.as_str().strip_prefix(OBJ_ENTRY_PREFIX) else {
          continue;
        };
        let raw = match meta.get(&meta_item.key).await {
          Ok(raw) => raw,
          Err(ObjErr::NotFound) => continue,
          Err(err) => return Err(err.into()),
        };
        let entry = PersistedObjEntry::decode(&raw)?;
        if entry.kind != EntryKind::Live {
          continue;
        }
        let key = ObjKey::parse(logical)?;
        item_li.push(ObjMeta {
          key,
          size_byte: entry.loc.orig_len,
          etag: entry.loc.etag,
          checksum: entry.loc.checksum,
          epoch: entry.loc.epoch,
          version: entry.loc.version,
        });
        if item_li.len() == want {
          break;
        }
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
      if cursor.is_none() {
        break;
      }
    }

    let truncated = item_li.len() > req.limit;
    if truncated {
      item_li.pop();
    }
    let next_cursor = truncated
      .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
      .flatten();
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> ObjStore for PoolCluster<B, M> {
  async fn put(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> ObjResult<ObjMeta> {
    self.put_ec(key, data, mode).await.map_err(ObjErr::from)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    self.get_ec(key).await.map_err(ObjErr::from)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_ec(key, range).await.map_err(ObjErr::from)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_ec(key).await.map_err(ObjErr::from)
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.delete_ec(key).await.map_err(ObjErr::from)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_page_ec(req).await.map_err(ObjErr::from)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self
      .fence_epoch_async(scope, epoch)
      .await
      .map_err(ObjErr::from)
  }
}
