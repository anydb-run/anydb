//! Durable WAL segment encoding, write-once SST publication, and CAS Manifest commit helpers.

use std::collections::VecDeque;

use anydb_kv_format::{
  CompressionKind, EntryKind, FormatErr, Manifest, SstBuilder, SstMeta, WalRecord, decode_manifest,
  encode_wal_batch, encode_wal_frame,
};
use anydb_spi_obj::{Epoch, ObjErr, ObjStore, PutMode};

use crate::{
  config::LsmCfg,
  error::{LsmErr, LsmResult},
  keys::{manifest_cas_key, manifest_key, map_obj_err, parse_key, sst_key_str},
  replay::MemTable,
};

pub(crate) type WalSegment = (u64, u64, Vec<u8>);

pub(crate) async fn load_manifest<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  epoch: Epoch,
) -> LsmResult<(Manifest, Option<u64>)> {
  let m_key = manifest_key(shard_id)?;
  match obj.head(&m_key).await {
    Ok(meta) => {
      let raw = obj.get(&m_key).await.map_err(map_obj_err)?;
      let mut manifest = decode_manifest(&raw)?;
      manifest.epoch = epoch.0;
      Ok((manifest, Some(meta.version)))
    }
    Err(ObjErr::NotFound) => Ok((
      Manifest {
        shard_id,
        epoch: epoch.0,
        next_sst_id: 1,
        wal_flushed_seq: 0,
        low_watermark_seq: 0,
        sst_li: Vec::new(),
      },
      None,
    )),
    Err(e) => Err(map_obj_err(e)),
  }
}

pub(crate) async fn write_sst_once<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  gen_id: u64,
  merged: MemTable,
) -> LsmResult<SstMeta> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let fence_mode = PutMode::Fence {
    scope: cfg.scope.clone(),
    epoch,
  };
  let mut builder = SstBuilder::new(cfg.block_size_byte).with_level(0)?;
  for (k, v) in &merged {
    match v {
      Some(bytes) => builder.push(k, EntryKind::Put, bytes)?,
      None => builder.push(k, EntryKind::Delete, &[])?,
    }
  }
  let built = builder.finish()?;
  let obj_key_str = sst_key_str(shard_id, gen_id);
  let obj_key = parse_key(&obj_key_str)?;

  match obj.head(&obj_key).await {
    Ok(existing) => {
      let same_owner = existing.epoch == epoch;
      let same_len = existing.size_byte == built.bytes.len() as u64;
      if same_owner && same_len && existing.checksum.verify(&built.bytes).is_ok() {
        return Ok(SstMeta {
          sst_id: gen_id,
          level: 0,
          obj_key: obj_key_str,
          min_key: built.min_key,
          max_key: built.max_key,
          size_byte: built.bytes.len() as u64,
          entry_cnt: built.entry_cnt,
        });
      }
      if existing.epoch > epoch {
        return Err(LsmErr::Fenced {
          expected: existing.epoch,
          actual: epoch,
        });
      }
      return Err(LsmErr::ManifestConflict { version: gen_id });
    }
    Err(ObjErr::NotFound) => {
      obj
        .put(&obj_key, &built.bytes, fence_mode)
        .await
        .map_err(map_obj_err)?;
    }
    Err(e) => return Err(map_obj_err(e)),
  }

  Ok(SstMeta {
    sst_id: gen_id,
    level: 0,
    obj_key: obj_key_str,
    min_key: built.min_key,
    max_key: built.max_key,
    size_byte: built.bytes.len() as u64,
    entry_cnt: built.entry_cnt,
  })
}

pub(crate) async fn publish_manifest_cas<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  cas_ver: u64,
  manifest_bytes: &[u8],
  expected_obj_ver: Option<u64>,
) -> LsmResult<u64> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let fence_mode = PutMode::Fence {
    scope: cfg.scope.clone(),
    epoch,
  };
  let m_key = manifest_key(shard_id)?;
  match obj.head(&m_key).await {
    Ok(remote_meta) => {
      if Some(remote_meta.version) != expected_obj_ver {
        let remote_bytes = obj.get(&m_key).await.map_err(map_obj_err)?;
        if remote_bytes == manifest_bytes {
          return Ok(remote_meta.version);
        }
        if remote_meta.epoch > epoch {
          return Err(LsmErr::Fenced {
            expected: remote_meta.epoch,
            actual: epoch,
          });
        }
        return Err(LsmErr::ManifestConflict { version: cas_ver });
      }
    }
    Err(ObjErr::NotFound) => {
      if expected_obj_ver.is_some() {
        return Err(LsmErr::ManifestConflict { version: cas_ver });
      }
    }
    Err(e) => return Err(map_obj_err(e)),
  }

  let cas_key = manifest_cas_key(shard_id, epoch, cas_ver)?;
  match obj.put(&cas_key, manifest_bytes, PutMode::IfAbsent).await {
    Ok(_) => {}
    Err(ObjErr::AlreadyExists) => {
      let existing = obj.get(&cas_key).await.map_err(map_obj_err)?;
      if existing != manifest_bytes {
        return Err(LsmErr::ManifestConflict { version: cas_ver });
      }
    }
    Err(e) => return Err(map_obj_err(e)),
  }

  let published = obj
    .put(&m_key, manifest_bytes, fence_mode)
    .await
    .map_err(map_obj_err)?;
  Ok(published.version)
}

pub(crate) fn trim_pending_up_to(pending: &mut VecDeque<(WalRecord, usize)>, seq: u64) -> usize {
  let mut removed_bytes = 0_usize;
  while pending.front().is_some_and(|(r, _)| r.seq <= seq) {
    if let Some((_, bytes)) = pending.pop_front() {
      removed_bytes = removed_bytes.saturating_add(bytes);
    }
  }
  removed_bytes
}

pub(crate) fn build_wal_segments(
  pending: &VecDeque<(WalRecord, usize)>,
  extra: &[WalRecord],
  split_at: Option<u64>,
) -> LsmResult<Vec<WalSegment>> {
  let mut before = Vec::new();
  let mut after = Vec::new();
  for (rec, _) in pending {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push(rec.clone());
    } else {
      after.push(rec.clone());
    }
  }
  for rec in extra {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push(rec.clone());
    } else {
      after.push(rec.clone());
    }
  }
  let mut out = Vec::with_capacity(2);
  if !before.is_empty() {
    out.push(encode_segment(&before)?);
  }
  if !after.is_empty() {
    out.push(encode_segment(&after)?);
  }
  Ok(out)
}

fn encode_segment(recs: &[WalRecord]) -> LsmResult<WalSegment> {
  let first_seq = recs.first().map_or(0, |r| r.seq);
  let last_seq = recs.last().map_or(0, |r| r.seq);
  if recs.len() == 1 {
    return Ok((first_seq, last_seq, encode_wal_frame(&recs[0])));
  }
  match encode_wal_batch(recs, CompressionKind::Lz4Frame) {
    Ok(bytes) => Ok((first_seq, last_seq, bytes)),
    Err(FormatErr::PayloadTooLarge { .. }) => {
      let mut out = Vec::new();
      for rec in recs {
        out.extend_from_slice(&encode_wal_frame(rec));
      }
      Ok((first_seq, last_seq, out))
    }
    Err(e) => Err(LsmErr::Format(e)),
  }
}
