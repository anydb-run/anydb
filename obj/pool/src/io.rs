//! Compress -> CRC32C -> EC pipeline writes, per-key CAS lock, and metadata helpers.

use std::time::{Duration, Instant};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, PutMatch,
};
use anydb_spi_type::Epoch;
use crc32c_simd::crc32c;
use ihash::hash64;
use tier_codec::{CodecKind as TierCodecKind, DefaultCodecPolicy, TierProfile};

use crate::{
  catalog::{EntryKind, PersistedObjEntry, make_chunk_shard_key, obj_entry_key},
  cluster::{DriveSnapshot, PoolCluster, WriteTarget},
  error::{PoolErr, PoolResult},
  hedged::{WriteQuorumOutcome, join_writes_quorum_with_tail},
  stats::EntryMetrics,
  types::{
    ChunkMeta, MAX_INLINE_ITEM_BYTES, ObjLocator, POOL_ALG_EC_SIMD, PoolCodec, PoolState,
    chunk_limit_for_profile, entry_storage_metrics,
  },
};

pub(crate) struct PreparedCasWrite<B> {
  pub(crate) epoch: Epoch,
  pub(crate) prev_logical_ver: u64,
  pub(crate) prev_live_metrics: Option<EntryMetrics>,
  pub(crate) ekey_match: PutMatch,
  pub(crate) target: WriteTarget,
  pub(crate) new_ver: u64,
  pub(crate) needed: usize,
  pub(crate) drive_li: DriveSnapshot<B>,
}

pub(crate) struct CasCommitInput {
  pub(crate) cond: PutCond,
  pub(crate) ekey_match: PutMatch,
  pub(crate) prev_logical_ver: u64,
  pub(crate) prev_live_metrics: Option<EntryMetrics>,
  pub(crate) target: WriteTarget,
  pub(crate) orig_len: u64,
  pub(crate) etag: u64,
  pub(crate) checksum: Checksum,
  pub(crate) epoch: Epoch,
  pub(crate) new_ver: u64,
  pub(crate) obj_codec: CodecKind,
  pub(crate) obj_high_entropy: bool,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) pack_needle_bytes: Option<u64>,
  pub(crate) inline_data: Option<Vec<u8>>,
}

pub(crate) struct ChunkWriteReq<'a> {
  pub(crate) chunk_idx: usize,
  pub(crate) raw_chunk: &'a [u8],
  pub(crate) cond: &'a PutCond,
  pub(crate) precomputed_crc32c: Option<u32>,
}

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

pub(crate) struct ReadTarget<B> {
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) inline_data: Option<Vec<u8>>,
  pub(crate) codec: PoolCodec,
  pub(crate) drive_li: DriveSnapshot<B>,
  pub(crate) fallback_li: DriveSnapshot<B>,
}

pub(crate) fn loc_to_meta(key: ObjKey, loc: ObjLocator) -> ObjMeta {
  ObjMeta {
    key,
    size_byte: loc.orig_len,
    etag: loc.etag,
    checksum: loc.checksum,
    epoch: loc.epoch,
    version: loc.version,
    codec: loc.codec,
    high_entropy_hint: loc.high_entropy_hint,
    stream_class: loc.stream_class,
  }
}

pub(crate) fn tier_for_cond(codec: CodecKind) -> TierProfile {
  match codec {
    CodecKind::Raw | CodecKind::Lz4Fast => TierProfile::Hot,
    CodecKind::MzstdFrame => TierProfile::Warm,
    CodecKind::MzstdSolidSubBlock => TierProfile::Cold,
  }
}

pub(crate) fn to_tier_codec(codec: CodecKind) -> TierCodecKind {
  match codec {
    CodecKind::Raw => TierCodecKind::Raw,
    CodecKind::Lz4Fast => TierCodecKind::Lz4Fast,
    CodecKind::MzstdFrame => TierCodecKind::MzstdFrame,
    CodecKind::MzstdSolidSubBlock => TierCodecKind::MzstdSolidSubBlock,
  }
}

fn from_tier_codec(codec: TierCodecKind) -> CodecKind {
  match codec {
    TierCodecKind::Raw => CodecKind::Raw,
    TierCodecKind::Lz4Fast => CodecKind::Lz4Fast,
    TierCodecKind::MzstdFrame => CodecKind::MzstdFrame,
    TierCodecKind::MzstdSolidSubBlock => CodecKind::MzstdSolidSubBlock,
  }
}

type EncodedShardPlan = (CodecKind, bool, u32, u32, Vec<Vec<u8>>);

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  fn encode_chunk_to_shards(
    &self,
    raw: &[u8],
    cond: &PutCond,
    pool_codec: &PoolCodec,
    precomputed_crc32c: Option<u32>,
  ) -> PoolResult<EncodedShardPlan> {
    if cond.codec == CodecKind::Raw {
      let stored_crc = precomputed_crc32c.unwrap_or_else(|| crc32c(raw));
      let shard_li = pool_codec.encode(raw)?;
      return Ok((
        CodecKind::Raw,
        cond.high_entropy_hint,
        raw.len() as u32,
        stored_crc,
        shard_li,
      ));
    }
    let tier = tier_for_cond(cond.codec);
    let policy = DefaultCodecPolicy::new();
    let encoded = self.with_codec(|codec_ref| {
      let frame = codec_ref
        .encode_ref_with_policy(raw, tier, cond.high_entropy_hint, &policy, None)
        .map_err(|e| PoolErr::Obj(ObjErr::Backend(Box::from(e.to_string()))))?;
      let chunk_codec = from_tier_codec(frame.codec);
      let stored_crc = match precomputed_crc32c {
        Some(v) if chunk_codec == CodecKind::Raw => v,
        _ => crc32c(frame.payload),
      };
      let shard_li = pool_codec.encode(frame.payload)?;
      Ok((
        chunk_codec,
        frame.high_entropy_hint,
        frame.payload.len() as u32,
        stored_crc,
        shard_li,
      ))
    })?;
    Ok(encoded)
  }

  pub(crate) async fn load_latest_entry(
    &self,
    key: &ObjKey,
  ) -> PoolResult<Option<PersistedObjEntry>> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    match meta.get(&ekey).await {
      Ok(obj) => Ok(Some(PersistedObjEntry::decode(&obj.data)?)),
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
    match meta.get(&ekey).await {
      Ok(obj) => Ok(Some((
        PersistedObjEntry::decode(&obj.data)?,
        obj.meta.version,
      ))),
      Err(ObjErr::NotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) fn record_drive_ok(&self, endpoint: &str, elapsed: Duration) {
    let now = Instant::now();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_ok(elapsed, now, &hcfg);
  }

  pub(crate) fn record_drive_err(&self, endpoint: &str) {
    let now = Instant::now();
    let mut st = self.state.borrow_mut();
    let hcfg = st.cfg.health;
    st.health_map
      .entry(endpoint.into())
      .or_default()
      .record_err(now, &hcfg);
  }

  pub(crate) fn record_drive_slow(&self, endpoint: &str) {
    let now = Instant::now();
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

  pub(crate) async fn resolve_for_read(&self, key: &ObjKey) -> PoolResult<ReadTarget<B>> {
    let entry = match self.load_latest_entry(key).await? {
      Some(entry) if entry.kind == EntryKind::Live => entry,
      Some(_) | None => return Err(PoolErr::Obj(ObjErr::NotFound)),
    };
    let loc = entry.loc;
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
    let quorum = usize::from(codec.profile().data_cnt);
    let (drive_li, fallback_li) =
      self.snapshot_drives_for_read(pool_idx, set_idx, Instant::now(), quorum);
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

  pub(crate) async fn prepare_cas_write(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    tier: Option<&str>,
  ) -> PoolResult<PreparedCasWrite<B>> {
    let epoch = cond.fence.as_ref().map_or(Epoch(0), |fence| fence.epoch);

    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let prev_live = existing.as_ref().filter(|(e, _)| e.kind == EntryKind::Live);
    let prev_logical_ver = prev_live.map_or(0, |(e, _)| e.loc.version);
    let prev_live_metrics = prev_live.map(|(e, _)| EntryMetrics::from_entry(e));
    let prev_any_ver = existing.as_ref().map_or(0, |(e, _)| e.loc.version);

    let ekey_match = match cond.match_cond {
      PutMatch::Overwrite => match existing {
        Some((_, meta_ver)) => PutMatch::IfVersion(meta_ver),
        None => PutMatch::IfAbsent,
      },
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
    let new_ver = {
      let mut st = self.state.borrow_mut();
      let allocated = prev_any_ver
        .max(st.next_ver.saturating_sub(1))
        .saturating_add(1);
      st.next_ver = allocated.saturating_add(1);
      allocated
    };
    let needed = target.codec.write_quorum();
    let drive_li =
      self.snapshot_drives_for_write(target.pool_idx, target.set_idx, Instant::now(), needed);

    Ok(PreparedCasWrite {
      epoch,
      prev_logical_ver,
      prev_live_metrics,
      ekey_match,
      target,
      new_ver,
      needed,
      drive_li,
    })
  }

  pub(crate) async fn write_chunk_shards(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteReq<'_>,
  ) -> PoolResult<ChunkMeta> {
    let ChunkWriteReq {
      chunk_idx,
      raw_chunk,
      cond,
      precomputed_crc32c,
    } = req;
    let (chunk_codec, chunk_high_entropy, stored_len, stored_crc, shard_li) =
      self.encode_chunk_to_shards(raw_chunk, cond, &prep.target.codec, precomputed_crc32c)?;

    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(chunk_high_entropy)
      .with_stream_class(cond.stream_class);

    let mut put_jobs = Vec::with_capacity(prep.drive_li.len());
    for (shard_idx, ((ep, drive_opt), shard_buf)) in prep.drive_li.iter().zip(shard_li).enumerate()
    {
      let Some(drive) = drive_opt.as_ref() else {
        continue;
      };
      let shard_key = make_chunk_shard_key(
        prep.target.pool_id,
        prep.target.set_id,
        prep.new_ver,
        chunk_idx,
        key,
        shard_idx,
      )?;
      put_jobs.push((
        ep.as_ref(),
        drive.clone(),
        shard_key,
        shard_buf,
        shard_cond.clone(),
      ));
    }

    const WRITE_TAIL_WINDOW: Duration = Duration::from_millis(800);
    let outcome = join_writes_quorum_with_tail(
      prep.needed,
      WRITE_TAIL_WINDOW,
      put_jobs
        .into_iter()
        .map(|(ep, drive, shard_key, shard_buf, shard_cond)| {
          (ep, async move {
            drive.put(&shard_key, &shard_buf, shard_cond).await
          })
        }),
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_err(ep),
      |ep| self.record_drive_slow(ep),
    )
    .await;

    match outcome {
      WriteQuorumOutcome::QuorumReached => {}
      WriteQuorumOutcome::Fatal(err) => return Err(PoolErr::Obj(err)),
      WriteQuorumOutcome::QuorumImpossible { succeeded } => {
        return Err(PoolErr::WriteQuorumFailed {
          needed: prep.needed,
          succeeded,
        });
      }
    }

    Ok(ChunkMeta {
      raw_len: raw_chunk.len() as u32,
      stored_len,
      stored_crc32c: stored_crc,
      codec: chunk_codec,
      high_entropy_hint: chunk_high_entropy,
      tier_id: 0,
      dict_id: 0,
    })
  }

  pub(crate) async fn commit_cas_entry(
    &self,
    key: &ObjKey,
    input: CasCommitInput,
  ) -> PoolResult<ObjMeta> {
    let loc = ObjLocator {
      pool_id: input.target.pool_id,
      set_id: input.target.set_id,
      profile: input.target.codec.profile(),
      orig_len: input.orig_len,
      etag: input.etag,
      checksum: input.checksum,
      epoch: input.epoch,
      version: input.new_ver,
      codec: input.obj_codec,
      high_entropy_hint: input.obj_high_entropy,
      stream_class: input.cond.stream_class,
    };
    let inline_len = input.inline_data.as_deref().map(<[u8]>::len);
    let (new_stored, new_phys) = entry_storage_metrics(loc.profile, &input.chunks, inline_len);
    let entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc,
      chunks: input.chunks,
      pack_needle_bytes: input.pack_needle_bytes,
      alg_id: POOL_ALG_EC_SIMD,
      incompat_flags: 0,
      stripe_flags: 0,
      inline_data: input.inline_data,
    };
    let encoded = entry.encode();
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let ekey = obj_entry_key(key)?;
    let _key_guard = key_locks.acquire(key.as_str()).await;
    let mut cur_match = input.ekey_match;
    let mut prev_live_metrics = input.prev_live_metrics;
    loop {
      let pub_cond = PutCond {
        fence: input.cond.fence.clone(),
        match_cond: cur_match,
        codec: input.obj_codec,
        high_entropy_hint: input.obj_high_entropy,
        stream_class: input.cond.stream_class,
      };
      match meta.put(&ekey, &encoded, pub_cond).await {
        Ok(_) => break,
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. })
          if matches!(input.cond.match_cond, PutMatch::Overwrite) =>
        {
          let latest = self.load_latest_entry_with_meta_ver(key).await?;
          if let Some((ref latest_entry, _)) = latest
            && latest_entry.loc.version >= input.new_ver
          {
            return Err(PoolErr::VersionConflict {
              expected: input.new_ver,
              actual: latest_entry.loc.version,
            });
          }
          prev_live_metrics = latest
            .as_ref()
            .filter(|(e, _)| e.kind == EntryKind::Live)
            .map(|(e, _)| EntryMetrics::from_entry(e));
          cur_match = match latest {
            Some((_, meta_ver)) => PutMatch::IfVersion(meta_ver),
            None => PutMatch::IfAbsent,
          };
        }
        Err(ObjErr::AlreadyExists) => {
          if let PutMatch::IfVersion(want_ver) = input.cond.match_cond {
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
          if matches!(input.cond.match_cond, PutMatch::IfAbsent) {
            return Err(PoolErr::Obj(ObjErr::AlreadyExists));
          }
          if let PutMatch::IfVersion(want_ver) = input.cond.match_cond {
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
            expected: input.prev_logical_ver,
            actual,
          });
        }
        Err(err) => return Err(err.into()),
      }
    }

    {
      let mut st = self.state.borrow_mut();
      if let Some(needle_bytes) = input.pack_needle_bytes {
        st.record_pack_put(prev_live_metrics, loc.orig_len, needle_bytes);
      } else {
        st.record_ordinary_put(prev_live_metrics, loc.orig_len, new_stored, new_phys);
      }
    }
    drop(_key_guard);
    self.flush_aux_if_dirty().await?;

    Ok(loc_to_meta(key.clone(), loc))
  }

  pub(crate) async fn put_ec_packed_raw(
    &self,
    key: &ObjKey,
    data: &[u8],
    mut cond: PutCond,
    needle_bytes: u64,
  ) -> PoolResult<ObjMeta> {
    cond.codec = CodecKind::Raw;
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_with_pack(
        key,
        data,
        PutEcOpts {
          cond,
          checksum,
          tier: None,
        },
        Some(needle_bytes),
      )
      .await
  }

  /// Stores a small object (`<= MAX_INLINE_ITEM_BYTES`) inline in catalog metadata
  /// with zero EC shard writes (`1.0x` physical amplification).
  pub async fn put_inline(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    if data.len() > MAX_INLINE_ITEM_BYTES {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: MAX_INLINE_ITEM_BYTES,
        actual: data.len(),
      }));
    }
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    let prep = self.prepare_cas_write(key, &cond, None).await?;
    let etag = hash64(data) ^ prep.new_ver;
    let obj_high_entropy = cond.high_entropy_hint;
    self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          ekey_match: prep.ekey_match,
          prev_logical_ver: prep.prev_logical_ver,
          prev_live_metrics: prep.prev_live_metrics,
          target: prep.target,
          orig_len: data.len() as u64,
          etag,
          checksum,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec: CodecKind::Raw,
          obj_high_entropy,
          chunks: Vec::new(),
          pack_needle_bytes: None,
          inline_data: Some(data.to_vec()),
        },
      )
      .await
  }

  /// Writes `data` routing `<= 16 KiB` inline (zero shard fan-out) and larger objects via EC.
  pub async fn put_tiered(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    if data.len() <= MAX_INLINE_ITEM_BYTES {
      self.put_inline(key, data, cond).await
    } else {
      self.put_ec(key, data, cond).await
    }
  }

  /// Executes `chunk -> compress -> crc32c_simd -> ec_simd -> Raw shard write` and commits atomically.
  pub async fn put_ec_cas(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
  ) -> PoolResult<ObjMeta> {
    self.put_ec_with_pack(key, data, opts, None).await
  }

  async fn put_ec_with_pack(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
    pack_needle_bytes: Option<u64>,
  ) -> PoolResult<ObjMeta> {
    let PutEcOpts {
      cond,
      checksum: expected,
      tier,
    } = opts;
    expected.verify(data)?;

    let prep = self.prepare_cas_write(key, &cond, tier).await?;
    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), cond.stream_class);
    if pack_needle_bytes.is_some() && data.len() > u32::MAX as usize {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: u32::MAX as usize,
        actual: data.len(),
      }));
    }
    let raw_slices: Vec<&[u8]> = if data.is_empty() || pack_needle_bytes.is_some() {
      vec![data]
    } else {
      data.chunks(chunk_limit).collect()
    };

    let mut chunk_metas = Vec::with_capacity(raw_slices.len());
    let mut all_high_entropy = !raw_slices.is_empty();
    let mut any_compressed_codec = None;
    let single_chunk_crc32c =
      (raw_slices.len() == 1 && expected.alg == ChecksumAlg::Crc32c).then_some(expected.value);

    for (chunk_idx, raw_chunk) in raw_slices.iter().enumerate() {
      let cmeta = self
        .write_chunk_shards(
          key,
          &prep,
          ChunkWriteReq {
            chunk_idx,
            raw_chunk,
            cond: &cond,
            precomputed_crc32c: single_chunk_crc32c,
          },
        )
        .await?;
      all_high_entropy &= cmeta.high_entropy_hint;
      if cmeta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
        any_compressed_codec = Some(cmeta.codec);
      }
      chunk_metas.push(cmeta);
    }

    let obj_codec = any_compressed_codec.unwrap_or(CodecKind::Raw);
    let obj_high_entropy = cond.high_entropy_hint || all_high_entropy;
    let etag = hash64(data) ^ prep.new_ver;
    self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          ekey_match: prep.ekey_match,
          prev_logical_ver: prep.prev_logical_ver,
          prev_live_metrics: prep.prev_live_metrics,
          target: prep.target,
          orig_len: data.len() as u64,
          etag,
          checksum: expected,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec,
          obj_high_entropy,
          chunks: chunk_metas,
          pack_needle_bytes,
          inline_data: None,
        },
      )
      .await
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
    Ok(loc_to_meta(key.clone(), loc))
  }
}
