//! Explicit versioned ordered KV SST format (`ASST` v1) and multi-way merge.

use std::collections::BTreeMap;

use anydb_kv_compact_spi::map_obj_err;
use anydb_spi_compact::{CompactErr, CompactResult, SstId};
use anydb_spi_obj::ObjKey;
use crc32fast::Hasher as Crc32;

/// Four-byte format magic for SST objects.
pub const SST_MAGIC: [u8; 4] = *b"ASST";
/// Supported SST binary format version.
pub const SST_VER: u16 = 1;

const HEADER_LEN: usize = 12; // magic(4) + ver(2) + reserved(2) + crc32c(4)

/// One versioned key-value record inside an `ASST` v1 file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
  /// User key bytes sorted ascending inside an SST.
  pub key: Vec<u8>,
  /// Monotonic write sequence number used to resolve overwrites.
  pub seq: u64,
  /// Value bytes, or `None` for a deletion tombstone.
  pub value: Option<Vec<u8>>,
}

/// Builds the canonical object storage key for one SST ID under `scope`.
pub fn sst_obj_key(scope: &str, id: SstId) -> CompactResult<ObjKey> {
  let raw = format!("sst/{scope}/{:020}.asst", id.0);
  ObjKey::parse(&raw).map_err(map_obj_err)
}

/// Encodes entries sorted by `(key ASC, seq DESC)` into an `ASST` v1 payload.
pub fn encode_sst(entry_li: &[SstEntry]) -> CompactResult<Vec<u8>> {
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut body = Vec::new();
  let cnt = u32::try_from(sorted.len()).map_err(|_| CompactErr::CorruptFormat)?;
  body.extend_from_slice(&cnt.to_le_bytes());
  for entry in sorted {
    let key_len = u32::try_from(entry.key.len()).map_err(|_| CompactErr::CorruptFormat)?;
    body.extend_from_slice(&key_len.to_le_bytes());
    body.extend_from_slice(&entry.key);
    body.extend_from_slice(&entry.seq.to_le_bytes());
    match &entry.value {
      None => body.push(0),
      Some(val) => {
        body.push(1);
        let val_len = u32::try_from(val.len()).map_err(|_| CompactErr::CorruptFormat)?;
        body.extend_from_slice(&val_len.to_le_bytes());
        body.extend_from_slice(val);
      }
    }
  }

  let crc = crc32(&body);
  let mut out = Vec::with_capacity(HEADER_LEN + body.len());
  out.extend_from_slice(&SST_MAGIC);
  out.extend_from_slice(&SST_VER.to_le_bytes());
  out.extend_from_slice(&0_u16.to_le_bytes());
  out.extend_from_slice(&crc.to_le_bytes());
  out.extend_from_slice(&body);
  Ok(out)
}

/// Decodes and validates an `ASST` v1 payload.
pub fn decode_sst(raw: &[u8]) -> CompactResult<Vec<SstEntry>> {
  if raw.len() < HEADER_LEN || raw[..4] != SST_MAGIC {
    return Err(CompactErr::CorruptFormat);
  }
  let ver = u16::from_le_bytes([raw[4], raw[5]]);
  if ver != SST_VER {
    return Err(CompactErr::CorruptFormat);
  }
  let expected_crc = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]);
  let body = &raw[HEADER_LEN..];
  if crc32(body) != expected_crc {
    return Err(CompactErr::CorruptFormat);
  }

  let mut pos = 0_usize;
  let cnt = read_u32(body, &mut pos)? as usize;
  let mut out = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    let key_len = read_u32(body, &mut pos)? as usize;
    let key = read_bytes(body, &mut pos, key_len)?.to_vec();
    let seq = read_u64(body, &mut pos)?;
    let kind = read_bytes(body, &mut pos, 1)?[0];
    let value = match kind {
      0 => None,
      1 => {
        let val_len = read_u32(body, &mut pos)? as usize;
        Some(read_bytes(body, &mut pos, val_len)?.to_vec())
      }
      _ => return Err(CompactErr::CorruptFormat),
    };
    out.push(SstEntry { key, seq, value });
  }
  if pos != body.len() {
    return Err(CompactErr::CorruptFormat);
  }
  Ok(out)
}

/// Merges multiple decoded SST entry lists, keeping the highest `seq` per key.
///
/// When `drop_tombstone` is `true`, keys whose newest record is a deletion
/// tombstone are omitted from the merged output.
pub fn merge_sst_li(sst_li: &[Vec<SstEntry>], drop_tombstone: bool) -> Vec<SstEntry> {
  let mut latest_map: BTreeMap<Vec<u8>, SstEntry> = BTreeMap::new();
  for entry_li in sst_li {
    for entry in entry_li {
      match latest_map.get(&entry.key) {
        Some(cur) if cur.seq >= entry.seq => {}
        _ => {
          latest_map.insert(entry.key.clone(), entry.clone());
        }
      }
    }
  }

  let mut out = Vec::with_capacity(latest_map.len());
  for entry in latest_map.into_values() {
    if drop_tombstone && entry.value.is_none() {
      continue;
    }
    out.push(entry);
  }
  out
}

fn crc32(data: &[u8]) -> u32 {
  let mut hasher = Crc32::new();
  hasher.update(data);
  hasher.finalize()
}

fn read_bytes<'a>(buf: &'a [u8], pos: &mut usize, len: usize) -> CompactResult<&'a [u8]> {
  let end = pos.checked_add(len).ok_or(CompactErr::CorruptFormat)?;
  if end > buf.len() {
    return Err(CompactErr::CorruptFormat);
  }
  let slice = &buf[*pos..end];
  *pos = end;
  Ok(slice)
}

fn read_u32(buf: &[u8], pos: &mut usize) -> CompactResult<u32> {
  let s = read_bytes(buf, pos, 4)?;
  Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
}

fn read_u64(buf: &[u8], pos: &mut usize) -> CompactResult<u64> {
  let s = read_bytes(buf, pos, 8)?;
  Ok(u64::from_le_bytes([
    s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
  ]))
}
