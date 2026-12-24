//! Durable WAL segment encoding, write-once SST publication, and CAS Manifest commit helpers.

use std::collections::VecDeque;

use anydb_kv_format::{
  CompressionKind, EntryKind, FormatErr, Manifest, SstBuilder, SstMeta, WalOp, WalRecord,
  decode_manifest, encode_wal_batch_ref, encode_wal_frame_ref,
};
use anydb_spi_obj::{CodecKind, ObjErr, ObjMeta, ObjStore, PutCond, PutMatch};
use anydb_spi_type::Epoch;

use crate::{
  config::LsmCfg,
  error::{LsmErr, LsmResult},
  keys::{manifest_key, map_obj_err, parse_key, sst_key_str},
  replay::MemTable,
};

pub(crate) type WalSegment = (u64, u64, Vec<u8>);

pub(crate) async fn load_manifest<O: ObjStore>(
  obj: &O,
  shard_id: u64,
  epoch: Epoch,
) -> LsmResult<(Manifest, Option<u64>)> {
  let m_key = manifest_key(shard_id)?;
  match obj.get(&m_key).await {
    Ok(obj_data) => {
      let mut manifest = decode_manifest(&obj_data.data)?;
      manifest.epoch = epoch.0;
      Ok((manifest, Some(obj_data.meta.version)))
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

fn verify_existing_sst(
  existing: &ObjMeta,
  epoch: Epoch,
  gen_id: u64,
  sst_bytes: &[u8],
) -> LsmResult<()> {
  let same_owner = existing.epoch == epoch;
  let same_len = existing.size_byte == sst_bytes.len() as u64;
  if same_owner && same_len && existing.checksum.verify(sst_bytes).is_ok() {
    return Ok(());
  }
  if existing.epoch > epoch {
    return Err(LsmErr::Fenced {
      expected: existing.epoch,
      actual: epoch,
    });
  }
  Err(LsmErr::ManifestConflict { version: gen_id })
}

pub(crate) async fn write_sst_once<O: ObjStore>(
  obj: &O,
  cfg: &LsmCfg,
  gen_id: u64,
  merged: MemTable,
) -> LsmResult<SstMeta> {
  let shard_id = cfg.shard_id;
  let epoch = cfg.epoch;
  let fence_cond = PutCond::fence(cfg.scope.clone(), epoch)
    .with_match(PutMatch::IfAbsent)
    .with_codec(CodecKind::Raw);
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
      verify_existing_sst(&existing, epoch, gen_id, &built.bytes)?;
    }
    Err(ObjErr::NotFound) => match obj.put(&obj_key, &built.bytes, fence_cond).await {
      Ok(_) => {}
      Err(ObjErr::AlreadyExists) => {
        let existing = obj.head(&obj_key).await.map_err(map_obj_err)?;
        verify_existing_sst(&existing, epoch, gen_id, &built.bytes)?;
      }
      Err(e) => return Err(map_obj_err(e)),
    },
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
  let match_cond = match expected_obj_ver {
    Some(ver) => PutMatch::IfVersion(ver),
    None => PutMatch::IfAbsent,
  };
  let cond = PutCond::fence(cfg.scope.clone(), epoch)
    .with_match(match_cond)
    .with_codec(CodecKind::Raw);
  let m_key = manifest_key(shard_id)?;
  match obj.put(&m_key, manifest_bytes, cond).await {
    Ok(published) => Ok(published.version),
    Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {
      let remote = obj.get(&m_key).await.map_err(map_obj_err)?;
      if remote.data == manifest_bytes {
        return Ok(remote.meta.version);
      }
      if remote.meta.epoch > epoch {
        return Err(LsmErr::Fenced {
          expected: remote.meta.epoch,
          actual: epoch,
        });
      }
      Err(LsmErr::ManifestConflict { version: cas_ver })
    }
    Err(e) => Err(map_obj_err(e)),
  }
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

pub(crate) fn build_wal_segments<'a>(
  pending: &'a VecDeque<(WalRecord, usize)>,
  extra: &[(u64, &'a [WalOp])],
  split_at: Option<u64>,
) -> LsmResult<Vec<WalSegment>> {
  let mut before: Vec<(u64, &[WalOp])> = Vec::new();
  let mut after: Vec<(u64, &[WalOp])> = Vec::new();
  for (rec, _) in pending {
    if let Some(boundary) = split_at
      && rec.seq <= boundary
    {
      before.push((rec.seq, rec.op_li()));
    } else {
      after.push((rec.seq, rec.op_li()));
    }
  }
  for &(seq, op_li) in extra {
    if let Some(boundary) = split_at
      && seq <= boundary
    {
      before.push((seq, op_li));
    } else {
      after.push((seq, op_li));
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

fn encode_segment(recs: &[(u64, &[WalOp])]) -> LsmResult<WalSegment> {
  let first_seq = recs.first().map_or(0, |&(seq, _)| seq);
  let last_seq = recs.last().map_or(0, |&(seq, _)| seq);
  if recs.len() == 1 {
    let (seq, op_li) = recs[0];
    return Ok((first_seq, last_seq, encode_wal_frame_ref(seq, op_li)?));
  }
  match encode_wal_batch_ref(recs, CompressionKind::Lz4Frame) {
    Ok(bytes) => Ok((first_seq, last_seq, bytes)),
    Err(FormatErr::PayloadTooLarge { .. }) => {
      let mut out = Vec::new();
      for &(seq, op_li) in recs {
        out.extend_from_slice(&encode_wal_frame_ref(seq, op_li)?);
      }
      Ok((first_seq, last_seq, out))
    }
    Err(e) => Err(LsmErr::Format(e)),
  }
}
