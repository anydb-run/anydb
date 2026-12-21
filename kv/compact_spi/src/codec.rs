//! Explicit versioned binary codec for `.compactions` state objects (`ACMP` v1).

use anydb_obj_api::Epoch;
use crc32fast::Hasher as Crc32;

use crate::{
  error::{CompactErr, CompactResult},
  types::{CompactionId, CompactionJob, CompactionStatus, CompactionsState, GcWatermark, SstId},
};

/// Four-byte format magic for `.compactions` objects.
pub const COMPACTIONS_MAGIC: [u8; 4] = *b"ACMP";
/// Supported binary format version.
pub const COMPACTIONS_VER: u16 = 1;

const HEADER_LEN: usize = 12; // magic(4) + ver(2) + reserved(2) + crc32c(4)

/// Encodes `state` into an `ACMP` v1 binary buffer with CRC32C verification.
pub fn encode_state(state: &CompactionsState) -> CompactResult<Vec<u8>> {
  let mut body = Vec::new();
  put_u64(&mut body, state.version);
  put_u64(&mut body, state.next_job_id);
  put_u64(&mut body, state.watermark.min_wal_seq);
  put_u64(&mut body, state.watermark.min_manifest_ver);
  put_sst_li(&mut body, &state.watermark.protected_sst_li)?;

  let job_cnt = u32::try_from(state.job_li.len()).map_err(|_| CompactErr::CorruptFormat)?;
  body.extend_from_slice(&job_cnt.to_le_bytes());
  for job in &state.job_li {
    put_u64(&mut body, job.id.0);
    put_str(&mut body, &job.scope)?;
    put_sst_li(&mut body, &job.input_sst_li)?;
    put_sst_li(&mut body, &job.output_sst_li)?;
    body.push(job.target_level);
    body.push(job.status as u8);
    put_opt_str(&mut body, job.worker_id.as_deref())?;
    put_u64(&mut body, job.epoch.0);
    put_u64(&mut body, job.heartbeat_ms);
    put_opt_str(&mut body, job.err_msg.as_deref())?;
  }

  let crc = crc32(&body);
  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&COMPACTIONS_MAGIC);
  out.extend_from_slice(&COMPACTIONS_VER.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes and verifies an `ACMP` v1 binary buffer.
pub fn decode_state(raw: &[u8]) -> CompactResult<CompactionsState> {
  if raw.len() < HEADER_LEN {
    return Err(CompactErr::CorruptFormat);
  }
  if raw[..4] != COMPACTIONS_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != COMPACTIONS_VER {
    return Err(CompactErr::CorruptFormat);
  }
  let expected_crc = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  let body = &raw[HEADER_LEN..];
  if crc32(body) != expected_crc {
    return Err(CompactErr::CorruptFormat);
  }

  let mut cur = Cursor::new(body);
  let version = cur.read_u64()?;
  let next_job_id = cur.read_u64()?;
  let min_wal_seq = cur.read_u64()?;
  let min_manifest_ver = cur.read_u64()?;
  let protected_sst_li = cur.read_sst_li()?;
  let job_cnt = cur.read_u32()? as usize;
  let mut job_li = Vec::with_capacity(job_cnt);

  for _ in 0..job_cnt {
    let id = CompactionId(cur.read_u64()?);
    let scope = cur.read_str()?;
    let input_sst_li = cur.read_sst_li()?;
    let output_sst_li = cur.read_sst_li()?;
    let target_level = cur.read_u8()?;
    let status = CompactionStatus::from_tag(cur.read_u8()?).ok_or(CompactErr::CorruptFormat)?;
    let worker_id = cur.read_opt_str()?;
    let epoch = Epoch(cur.read_u64()?);
    let heartbeat_ms = cur.read_u64()?;
    let err_msg = cur.read_opt_str()?;
    job_li.push(CompactionJob {
      id,
      scope,
      input_sst_li,
      output_sst_li,
      target_level,
      status,
      worker_id,
      epoch,
      heartbeat_ms,
      err_msg,
    });
  }

  if cur.pos != body.len() {
    return Err(CompactErr::CorruptFormat);
  }

  Ok(CompactionsState {
    version,
    next_job_id,
    job_li,
    watermark: GcWatermark {
      min_wal_seq,
      min_manifest_ver,
      protected_sst_li,
    },
  })
}

fn crc32(data: &[u8]) -> u32 {
  let mut hasher = Crc32::new();
  hasher.update(data);
  hasher.finalize()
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

  fn read_sst_li(&mut self) -> CompactResult<Vec<SstId>> {
    let cnt = self.read_u32()? as usize;
    let mut out = Vec::with_capacity(cnt);
    for _ in 0..cnt {
      out.push(SstId(self.read_u64()?));
    }
    Ok(out)
  }
}
