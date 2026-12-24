//! Explicit versioned binary codec for `.compactions` CAS objects (`ACMP` v2).
//!
//! Header layout (`36` bytes):
//! `magic(4) | ver(2) | flags(2) | compactor_epoch(8) | manifest_ver(8) | min_l0_ulid_ms(8) | crc32c(4)`
//!
//! Persisting `compactor_epoch`, `manifest_ver`, and `min_l0_ulid_ms` directly
//! inside the CRC-protected object header ensures every CAS version carries its
//! authoritative fencing state without in-memory `FenceState` drift.

use anydb_spi_compact::{
  CompactErr, CompactResult, CompactState, CompactionJob, CompactionJobState,
  CompactionManifestFence, GcWatermark, SstId,
};
use anydb_spi_type::{Epoch, JobId, ShardId};
use crc32fast::Hasher as Crc32;

/// Four-byte format magic for `.compactions` objects.
pub const COMPACTIONS_MAGIC: [u8; 4] = *b"ACMP";
/// Supported binary format version with CAS header fencing, proof metadata, and monotonic SST counter.
pub const COMPACTIONS_VER: u16 = 4;
/// Fixed `.compactions` CAS header length in bytes.
pub const HEADER_LEN: usize = 36;

/// Persisted `.compactions` CAS record combining [`CompactState`], SST pins, and monotonic SST ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionsRecord {
  /// Authoritative SPI coordinator state (including header fence fields).
  pub state: CompactState,
  /// Explicit SST pins protected from garbage collection.
  pub protected_sst_li: Vec<SstId>,
  /// Monotonic next output SST ID persisted alongside `.compactions` CAS versions.
  pub next_sst_id: u64,
}

impl Default for CompactionsRecord {
  fn default() -> Self {
    Self {
      state: CompactState::default(),
      protected_sst_li: Vec::new(),
      next_sst_id: 1,
    }
  }
}

/// Encodes `state` into an `ACMP` v4 CAS payload with header fence fields.
pub fn encode_state(state: &CompactState) -> CompactResult<Vec<u8>> {
  let rec = CompactionsRecord {
    state: state.clone(),
    protected_sst_li: Vec::new(),
    next_sst_id: 1,
  };
  encode_record(&rec)
}

/// Encodes a full [`CompactionsRecord`] into an `ACMP` v2 CAS payload.
pub fn encode_record(rec: &CompactionsRecord) -> CompactResult<Vec<u8>> {
  let state = &rec.state;
  if state.manifest_fence.compactor_epoch != state.epoch {
    return Err(CompactErr::StaleEpoch {
      expected: state.epoch,
      actual: state.manifest_fence.compactor_epoch,
    });
  }

  let mut body = Vec::new();
  put_u64(&mut body, state.version);
  put_u64(&mut body, state.next_job_id);
  put_u64(&mut body, rec.next_sst_id.max(1));
  put_u64(&mut body, state.watermark.min_wal_seq);
  put_u64(&mut body, state.watermark.min_manifest_ver);
  put_sst_li(&mut body, &rec.protected_sst_li)?;

  let job_cnt = u32::try_from(state.job_li.len()).map_err(|_| CompactErr::CorruptFormat)?;
  body.extend_from_slice(&job_cnt.to_le_bytes());
  for job in &state.job_li {
    put_u64(&mut body, job.id.get());
    put_u64(&mut body, job.shard.0);
    put_sst_li(&mut body, &job.input_sst_li)?;
    put_sst_li(&mut body, &job.output_sst_li)?;
    body.push(job.target_level);
    body.push(job.state as u8);
    put_opt_str(&mut body, job.worker_id.as_deref())?;
    put_u64(&mut body, job.epoch.0);
    put_u64(&mut body, job.manifest_ver);
    put_opt_u64(&mut body, job.published_manifest_ver);
    put_u64(&mut body, job.heartbeat_ms);
    put_opt_str(&mut body, job.err_msg.as_deref())?;
  }

  let mut prefix = Vec::with_capacity(32);
  prefix.extend_from_slice(&COMPACTIONS_MAGIC);
  prefix.extend_from_slice(&COMPACTIONS_VER.to_le_bytes());
  prefix.extend_from_slice(&0_u16.to_le_bytes());
  put_u64(&mut prefix, state.manifest_fence.compactor_epoch.0);
  put_u64(&mut prefix, state.manifest_fence.manifest_ver);
  put_u64(&mut prefix, state.manifest_fence.min_l0_ulid_ms);

  let mut hasher = Crc32::new();
  hasher.update(&prefix[8..]);
  hasher.update(&body);
  let crc = hasher.finalize();

  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&prefix);
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes and verifies an `ACMP` v2 CAS payload into [`CompactState`].
pub fn decode_state(raw: &[u8]) -> CompactResult<CompactState> {
  decode_record(raw).map(|rec| rec.state)
}

/// Decodes and verifies an `ACMP` v3 CAS payload into [`CompactionsRecord`].
pub fn decode_record(raw: &[u8]) -> CompactResult<CompactionsRecord> {
  if raw.len() < HEADER_LEN || raw[..4] != COMPACTIONS_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != COMPACTIONS_VER {
    return Err(CompactErr::CorruptFormat);
  }
  let compactor_epoch = Epoch(read_arr_u64(&raw[8..16])?);
  let manifest_ver = read_arr_u64(&raw[16..24])?;
  let min_l0_ulid_ms = read_arr_u64(&raw[24..32])?;
  let expected_crc = u32::from_le_bytes([raw[32], raw[33], raw[34], raw[35]]);
  let body = &raw[HEADER_LEN..];

  let mut hasher = Crc32::new();
  hasher.update(&raw[8..32]);
  hasher.update(body);
  if hasher.finalize() != expected_crc {
    return Err(CompactErr::CorruptFormat);
  }

  let mut cur = Cursor::new(body);
  let version = cur.read_u64()?;
  let next_job_id = cur.read_u64()?;
  let next_sst_id = cur.read_u64()?.max(1);
  let min_wal_seq = cur.read_u64()?;
  let min_manifest_ver = cur.read_u64()?;
  let protected_sst_li = cur.read_sst_li()?;
  let job_cnt = cur.read_u32()? as usize;
  let mut job_li = Vec::with_capacity(job_cnt);

  for _ in 0..job_cnt {
    let id = JobId::new(cur.read_u64()?).ok_or(CompactErr::CorruptFormat)?;
    let shard = ShardId::new(cur.read_u64()?);
    let input_sst_li = cur.read_sst_li()?;
    let output_sst_li = cur.read_sst_li()?;
    let target_level = cur.read_u8()?;
    let state = CompactionJobState::from_tag(cur.read_u8()?).ok_or(CompactErr::CorruptFormat)?;
    let worker_id = cur.read_opt_str()?;
    let epoch = Epoch(cur.read_u64()?);
    let job_manifest_ver = cur.read_u64()?;
    let published_manifest_ver = cur.read_opt_u64()?;
    let heartbeat_ms = cur.read_u64()?;
    let err_msg = cur.read_opt_str()?;
    job_li.push(CompactionJob {
      id,
      shard,
      input_sst_li,
      output_sst_li,
      target_level,
      state,
      worker_id,
      epoch,
      manifest_ver: job_manifest_ver,
      published_manifest_ver,
      heartbeat_ms,
      err_msg,
    });
  }

  if cur.pos != body.len() {
    return Err(CompactErr::CorruptFormat);
  }

  Ok(CompactionsRecord {
    state: CompactState {
      version,
      epoch: compactor_epoch,
      manifest_fence: CompactionManifestFence {
        compactor_epoch,
        manifest_ver,
        min_l0_ulid_ms,
      },
      next_job_id,
      job_li,
      watermark: GcWatermark {
        min_wal_seq,
        min_manifest_ver,
      },
    },
    protected_sst_li,
    next_sst_id,
  })
}

fn read_arr_u64(slice: &[u8]) -> CompactResult<u64> {
  let arr: [u8; 8] = slice.try_into().map_err(|_| CompactErr::CorruptFormat)?;
  Ok(u64::from_le_bytes(arr))
}

fn put_u64(dst: &mut Vec<u8>, val: u64) {
  dst.extend_from_slice(&val.to_le_bytes());
}

fn put_sst_li(dst: &mut Vec<u8>, sst_li: &[SstId]) -> CompactResult<()> {
  let cnt = u32::try_from(sst_li.len()).map_err(|_| CompactErr::CorruptFormat)?;
  dst.extend_from_slice(&cnt.to_le_bytes());
  for sst in sst_li {
    put_u64(dst, sst.0);
  }
  Ok(())
}

fn put_str(dst: &mut Vec<u8>, text: &str) -> CompactResult<()> {
  let len = u32::try_from(text.len()).map_err(|_| CompactErr::CorruptFormat)?;
  dst.extend_from_slice(&len.to_le_bytes());
  dst.extend_from_slice(text.as_bytes());
  Ok(())
}

fn put_opt_str(dst: &mut Vec<u8>, text: Option<&str>) -> CompactResult<()> {
  match text {
    None => dst.push(0),
    Some(val) => {
      dst.push(1);
      put_str(dst, val)?;
    }
  }
  Ok(())
}

fn put_opt_u64(dst: &mut Vec<u8>, val: Option<u64>) {
  match val {
    None => dst.push(0),
    Some(v) => {
      dst.push(1);
      put_u64(dst, v);
    }
  }
}

struct Cursor<'a> {
  buf: &'a [u8],
  pos: usize,
}

impl<'a> Cursor<'a> {
  fn new(buf: &'a [u8]) -> Self {
    Self { buf, pos: 0 }
  }

  fn take(&mut self, n: usize) -> CompactResult<&'a [u8]> {
    let end = self.pos.checked_add(n).ok_or(CompactErr::CorruptFormat)?;
    if end > self.buf.len() {
      return Err(CompactErr::CorruptFormat);
    }
    let slice = &self.buf[self.pos..end];
    self.pos = end;
    Ok(slice)
  }

  fn read_u8(&mut self) -> CompactResult<u8> {
    Ok(self.take(1)?[0])
  }

  fn read_u32(&mut self) -> CompactResult<u32> {
    let s = self.take(4)?;
    Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
  }

  fn read_u64(&mut self) -> CompactResult<u64> {
    let s = self.take(8)?;
    Ok(u64::from_le_bytes([
      s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
    ]))
  }

  fn read_str(&mut self) -> CompactResult<Box<str>> {
    let len = self.read_u32()? as usize;
    let raw = self.take(len)?;
    let text = str::from_utf8(raw).map_err(|_| CompactErr::CorruptFormat)?;
    Ok(text.into())
  }

  fn read_opt_str(&mut self) -> CompactResult<Option<Box<str>>> {
    match self.read_u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.read_str()?)),
      _ => Err(CompactErr::CorruptFormat),
    }
  }

  fn read_opt_u64(&mut self) -> CompactResult<Option<u64>> {
    match self.read_u8()? {
      0 => Ok(None),
      1 => Ok(Some(self.read_u64()?)),
      _ => Err(CompactErr::CorruptFormat),
    }
  }

  fn read_sst_li(&mut self) -> CompactResult<Vec<SstId>> {
    let cnt = self.read_u32()? as usize;
    let mut out = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      out.push(SstId(self.read_u64()?));
    }
    Ok(out)
  }
}
