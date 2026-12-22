//! Pool cluster routing, online hot expansion, EC writes, and exact range reads.

use std::{cell::RefCell, rc::Rc};

use anydb_obj_api::{
  Checksum, ChecksumAlg, Epoch, ObjErr, ObjKey, ObjMeta, ObjStore, PoolId, PutMode, RangeSpec,
  SetId,
};
use anydb_obj_ec::{EcCodec, EcProfile, map_range};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

use crate::{
  error::{PoolErr, PoolResult},
  types::{ErasureSetCfg, ExpandTicket, ObjLocator, PoolCfg},
};

struct ActivePool<B> {
  pool_id: PoolId,
  weight: u32,
  codec: EcCodec,
  set_li: Vec<ErasureSetCfg<B>>,
  set_idx_map: HashMap<SetId, usize>,
}

struct WriteTarget {
  pool_id: PoolId,
  set_id: SetId,
  codec: EcCodec,
  pool_idx: usize,
  set_idx: usize,
}

struct ReadTarget<B> {
  loc: ObjLocator,
  codec: EcCodec,
  drive_li: Vec<Option<B>>,
}

struct ClusterState<B> {
  cluster_gen: u64,
  profile: Option<EcProfile>,
  pool_li: Vec<ActivePool<B>>,
  pool_idx_map: HashMap<PoolId, usize>,
  endpoint_set: HashSet<Box<str>>,
  locator_map: HashMap<Box<str>, ObjLocator>,
  fence_map: HashMap<Box<str>, Epoch>,
  write_cursor: u64,
  next_ver: u64,
  checksum_alg: ChecksumAlg,
}

/// Single-threaded erasure-coded storage pool cluster supporting zero-downtime expansion.
#[derive(Clone)]
pub struct PoolCluster<B> {
  state: Rc<RefCell<ClusterState<B>>>,
}

impl<B> Default for PoolCluster<B> {
  fn default() -> Self {
    Self::new()
  }
}

impl<B> PoolCluster<B> {
  /// Creates an empty pool cluster using CRC32C by default.
  pub fn new() -> Self {
    Self::with_checksum_alg(ChecksumAlg::default())
  }

  /// Creates an empty pool cluster configured with `checksum_alg`.
  pub fn with_checksum_alg(checksum_alg: ChecksumAlg) -> Self {
    Self {
      state: Rc::new(RefCell::new(ClusterState {
        cluster_gen: 0,
        profile: None,
        pool_li: Vec::new(),
        pool_idx_map: HashMap::new(),
        endpoint_set: HashSet::new(),
        locator_map: HashMap::new(),
        fence_map: HashMap::new(),
        write_cursor: 0,
        next_ver: 1,
        checksum_alg,
      })),
    }
  }

  /// Current routing topology generation, incremented on every committed expansion.
  pub fn generation(&self) -> u64 {
    self.state.borrow().cluster_gen
  }

  /// Number of active pools currently serving reads.
  pub fn pool_cnt(&self) -> usize {
    self.state.borrow().pool_li.len()
  }

  /// Updates the write weight of an existing pool (`0` drains new writes while preserving reads).
  pub fn set_pool_weight(&self, pool_id: PoolId, weight: u32) -> PoolResult<()> {
    let mut state = self.state.borrow_mut();
    let idx = *state
      .pool_idx_map
      .get(&pool_id)
      .ok_or(PoolErr::UnknownPool(pool_id))?;
    state.pool_li[idx].weight = weight;
    Ok(())
  }

  /// Toggles the online flag of a specific drive endpoint across active pools.
  pub fn set_drive_online(&self, endpoint: &str, online: bool) -> bool {
    let mut state = self.state.borrow_mut();
    for pool in &mut state.pool_li {
      for set in &mut pool.set_li {
        for drive in &mut set.drive_li {
          if drive.endpoint.as_ref() == endpoint {
            drive.online = online;
            return true;
          }
        }
      }
    }
    false
  }

  /// Looks up the placement locator for an existing object key.
  pub fn locator(&self, key: &ObjKey) -> Option<ObjLocator> {
    self.state.borrow().locator_map.get(key.as_str()).copied()
  }

  /// Step 1 of online expansion: validates candidate pool without altering routing.
  pub fn preflight_expand(&self, cfg: PoolCfg<B>) -> PoolResult<ExpandTicket<B>> {
    let state = self.state.borrow();
    if state.pool_idx_map.contains_key(&cfg.pool_id) {
      return Err(PoolErr::DuplicatePool(cfg.pool_id));
    }
    if cfg.weight == 0 {
      return Err(PoolErr::ZeroWeight);
    }
    if cfg.set_li.is_empty() {
      return Err(PoolErr::EmptyConfig);
    }
    // Validate EC profile consistency across all pools in the cluster.
    EcCodec::new(cfg.profile)?;
    if let Some(existing) = state.profile
      && existing != cfg.profile
    {
      return Err(PoolErr::ProfileMismatch);
    }

    let expected_drives = cfg.profile.total_cnt();
    let mut seen_endpoint = HashSet::new();
    let mut seen_set = HashSet::new();
    for set in &cfg.set_li {
      if !seen_set.insert(set.set_id) {
        return Err(PoolErr::EmptyConfig);
      }
      if set.drive_li.len() != expected_drives {
        return Err(PoolErr::DriveCountMismatch {
          expected: expected_drives,
          actual: set.drive_li.len(),
        });
      }
      for drive in &set.drive_li {
        if !drive.online {
          return Err(PoolErr::DriveOffline(drive.endpoint.clone()));
        }
        if state.endpoint_set.contains(drive.endpoint.as_ref())
          || !seen_endpoint.insert(drive.endpoint.clone())
        {
          return Err(PoolErr::DuplicateEndpoint(drive.endpoint.clone()));
        }
      }
    }

    Ok(ExpandTicket {
      expected_gen: state.cluster_gen,
      cfg,
    })
  }

  /// Step 2 of online expansion: atomically attaches a preflighted pool to the routing table.
  pub fn commit_expand(&self, ticket: ExpandTicket<B>) -> PoolResult<u64> {
    let mut state = self.state.borrow_mut();
    if ticket.expected_gen != state.cluster_gen {
      return Err(PoolErr::StaleTicket);
    }
    let cfg = ticket.cfg;
    let codec = EcCodec::new(cfg.profile)?;
    let mut set_idx_map = HashMap::with_capacity(cfg.set_li.len());
    for (idx, set) in cfg.set_li.iter().enumerate() {
      set_idx_map.insert(set.set_id, idx);
      for drive in &set.drive_li {
        state.endpoint_set.insert(drive.endpoint.clone());
      }
    }

    let pool_idx = state.pool_li.len();
    state.pool_idx_map.insert(cfg.pool_id, pool_idx);
    state.pool_li.push(ActivePool {
      pool_id: cfg.pool_id,
      weight: cfg.weight,
      codec,
      set_li: cfg.set_li,
      set_idx_map,
    });
    if state.profile.is_none() {
      state.profile = Some(cfg.profile);
    }
    state.cluster_gen = state.cluster_gen.wrapping_add(1);
    Ok(state.cluster_gen)
  }

  fn select_target(&self) -> PoolResult<WriteTarget> {
    let mut state = self.state.borrow_mut();
    if state.pool_li.is_empty() {
      return Err(PoolErr::NoActivePool);
    }
    let total_weight: u64 = state.pool_li.iter().map(|p| u64::from(p.weight)).sum();
    if total_weight == 0 {
      return Err(PoolErr::NoWritablePool);
    }
    let pick = state.write_cursor % total_weight;
    state.write_cursor = state.write_cursor.wrapping_add(1);

    let mut acc = 0_u64;
    let mut chosen_pool_idx = 0;
    for (idx, pool) in state.pool_li.iter().enumerate() {
      acc += u64::from(pool.weight);
      if pick < acc {
        chosen_pool_idx = idx;
        break;
      }
    }
    let pool = &state.pool_li[chosen_pool_idx];
    let set_idx = (state.write_cursor as usize) % pool.set_li.len();
    let set_id = pool.set_li[set_idx].set_id;
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id,
      codec: pool.codec.clone(),
      pool_idx: chosen_pool_idx,
      set_idx,
    })
  }
}

impl<B: ObjStore + Clone> PoolCluster<B> {
  /// Step 3 write path: erasure-codes `data` and writes shards across the selected pool/set.
  pub async fn put_ec(&self, key: &ObjKey, data: &[u8], mode: PutMode) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self.put_ec_verified(key, data, mode, checksum).await
  }

  /// Verifies `expected` against `data` before encoding shards, writing drives, or publishing.
  pub async fn put_ec_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    mode: PutMode,
    expected: Checksum,
  ) -> PoolResult<ObjMeta> {
    expected.verify(data)?;
    let epoch = self.check_put_mode(key, &mode)?;
    let target = self.select_target()?;
    let shard_li = target.codec.encode(data)?;
    let drive_li = self.snapshot_drives(target.pool_idx, target.set_idx);

    let mut ok_cnt = 0_usize;
    for (shard_idx, (drive_opt, shard_buf)) in drive_li.into_iter().zip(shard_li).enumerate() {
      let Some(drive) = drive_opt else {
        continue;
      };
      let shard_key = make_shard_key(target.pool_id, target.set_id, key, shard_idx)?;
      if drive
        .put(&shard_key, &shard_buf, PutMode::Overwrite)
        .await
        .is_ok()
      {
        ok_cnt += 1;
      }
    }

    let profile = target.codec.profile();
    let needed = usize::from(profile.data_cnt) + usize::from(profile.parity_cnt > 0);
    if ok_cnt < needed {
      return Err(PoolErr::WriteQuorumFailed {
        needed,
        succeeded: ok_cnt,
      });
    }

    let mut state = self.state.borrow_mut();
    let version = state.next_ver;
    state.next_ver = state.next_ver.wrapping_add(1);
    let etag = hash64(data) ^ version;
    state.locator_map.insert(
      key.as_str().into(),
      ObjLocator {
        pool_id: target.pool_id,
        set_id: target.set_id,
        orig_len: data.len() as u64,
        checksum: expected,
        epoch,
        version,
      },
    );
    Ok(ObjMeta {
      key: key.clone(),
      size_byte: data.len() as u64,
      etag,
      checksum: expected,
      epoch,
      version,
    })
  }

  /// Reads an entire object from its original pool, reconstructing missing/corrupt shards.
  pub async fn get_ec(&self, key: &ObjKey) -> PoolResult<Vec<u8>> {
    let target = self.resolve_for_read(key)?;
    let mut shard_li = Vec::with_capacity(target.drive_li.len());
    for (shard_idx, drive_opt) in target.drive_li.into_iter().enumerate() {
      let Some(drive) = drive_opt else {
        shard_li.push(None);
        continue;
      };
      let shard_key = make_shard_key(target.loc.pool_id, target.loc.set_id, key, shard_idx)?;
      match drive.get(&shard_key).await {
        Ok(buf) => shard_li.push(Some(buf)),
        Err(_) => shard_li.push(None),
      }
    }
    let out = target
      .codec
      .reconstruct(&mut shard_li, target.loc.orig_len as usize)?;
    target.loc.checksum.verify(&out)?;
    Ok(out)
  }

  /// Reads an exact byte slice `[off, off + len)`, falling back to stripe reconstruction on fault.
  pub async fn range_read_ec(&self, key: &ObjKey, range: RangeSpec) -> PoolResult<Vec<u8>> {
    let ReadTarget {
      loc,
      codec,
      drive_li,
    } = self.resolve_for_read(key)?;
    let profile = codec.profile();
    let plan_li = map_range(&profile, loc.orig_len, range)?;
    let unit = profile.shard_stripe_byte();
    let mut out = vec![0_u8; range.len as usize];

    for plan in plan_li {
      let mut missing_stripe = false;
      for slice in &plan.slice_li {
        let Some(drive) = drive_li.get(slice.shard_idx).and_then(Option::as_ref) else {
          missing_stripe = true;
          break;
        };
        let shard_key = make_shard_key(loc.pool_id, loc.set_id, key, slice.shard_idx)?;
        let req = RangeSpec {
          off: slice.shard_off,
          len: slice.len as u32,
        };
        match drive.range_read(&shard_key, req).await {
          Ok(chunk) if chunk.len() == slice.len => {
            out[slice.out_off..slice.out_off + slice.len].copy_from_slice(&chunk);
          }
          _ => {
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
        for (shard_idx, drive_opt) in drive_li.iter().enumerate() {
          let Some(drive) = drive_opt else {
            stripe_shards.push(None);
            continue;
          };
          let shard_key = make_shard_key(loc.pool_id, loc.set_id, key, shard_idx)?;
          match drive.range_read(&shard_key, stripe_req).await {
            Ok(chunk) if chunk.len() == unit => stripe_shards.push(Some(chunk)),
            _ => stripe_shards.push(None),
          }
        }
        let stripe_len = (profile.stripe_byte as usize)
          .min(loc.orig_len.saturating_sub(plan.stripe_idx * u64::from(profile.stripe_byte)) as usize);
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

  /// Advances the fencing epoch strictly monotonically for `scope`.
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

  fn check_put_mode(&self, key: &ObjKey, mode: &PutMode) -> PoolResult<Epoch> {
    let state = self.state.borrow();
    match mode {
      PutMode::Overwrite => Ok(Epoch(0)),
      PutMode::IfAbsent => {
        if state.locator_map.contains_key(key.as_str()) {
          Err(PoolErr::Obj(ObjErr::AlreadyExists))
        } else {
          Ok(Epoch(0))
        }
      }
      PutMode::Fence { scope, epoch } => {
        if let Some(&fenced) = state.fence_map.get(scope.as_ref())
          && *epoch < fenced
        {
          return Err(PoolErr::Obj(ObjErr::StaleEpoch {
            expected: fenced,
            actual: *epoch,
          }));
        }
        Ok(*epoch)
      }
    }
  }

  fn snapshot_drives(&self, pool_idx: usize, set_idx: usize) -> Vec<Option<B>> {
    let state = self.state.borrow();
    state.pool_li[pool_idx].set_li[set_idx]
      .drive_li
      .iter()
      .map(|d| d.online.then(|| d.store.clone()))
      .collect()
  }

  fn resolve_for_read(&self, key: &ObjKey) -> PoolResult<ReadTarget<B>> {
    let state = self.state.borrow();
    let loc = *state
      .locator_map
      .get(key.as_str())
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    let pool_idx = *state
      .pool_idx_map
      .get(&loc.pool_id)
      .ok_or(PoolErr::UnknownPool(loc.pool_id))?;
    let pool = &state.pool_li[pool_idx];
    let set_idx = *pool
      .set_idx_map
      .get(&loc.set_id)
      .ok_or(PoolErr::UnknownPool(loc.pool_id))?;
    let drive_li = pool.set_li[set_idx]
      .drive_li
      .iter()
      .map(|d| d.online.then(|| d.store.clone()))
      .collect();
    Ok(ReadTarget {
      loc,
      codec: pool.codec.clone(),
      drive_li,
    })
  }
}

fn make_shard_key(pool_id: PoolId, set_id: SetId, key: &ObjKey, shard_idx: usize) -> PoolResult<ObjKey> {
  let raw = format!(
    "p/{}/s/{}/o/{}/d/{shard_idx}",
    pool_id.0,
    set_id.0,
    key.as_str()
  );
  Ok(ObjKey::parse(&raw)?)
}
