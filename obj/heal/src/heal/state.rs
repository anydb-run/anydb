//! Persistent resume state and isolated staging storage helpers for windowed EC healing.

use core::future::Future;
use std::collections::BTreeMap;

use anydb_spi_obj::{
  CodecKind, DeleteCond, ListCursor, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond,
};
use crc32c_simd::crc32c;
use icode::{Decode, Encode};

use crate::{
  error::{HealErr, HealResult},
  heal::obj_err,
};

const STATE_MAGIC: [u8; 4] = *b"HLP1";
const STAGE_ROOT_PREFIX: &str = "sys/heal/stage/";
const STAGE_SWEEP_MAX_PER_DRIVE: usize = 256;

#[derive(Debug, Clone)]
pub(crate) struct RawStagePart {
  pub(crate) target_idx: usize,
  pub(crate) off: u64,
  pub(crate) len: u64,
  pub(crate) host_idx: usize,
  pub(crate) key: ObjKey,
}

#[derive(Debug, Clone)]
pub(crate) struct StagedPart {
  pub(crate) off: u64,
  pub(crate) len: u64,
  pub(crate) host_idx: usize,
  pub(crate) key: ObjKey,
}

pub(crate) type DriveKeyPair = (usize, ObjKey);
pub(crate) type StagedTargetList = Vec<(Vec<StagedPart>, u64)>;
pub(crate) type StagedPartition = (StagedTargetList, Vec<DriveKeyPair>);

#[derive(Debug, Clone)]
pub(crate) struct DriveProbe {
  pub(crate) raw_parts: Vec<RawStagePart>,
  pub(crate) orphan_keys: Vec<DriveKeyPair>,
  pub(crate) state_keys: Vec<DriveKeyPair>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct HealResumeState {
  pub(crate) scan_off: u64,
  pub(crate) seq: u64,
  pub(crate) bad_mask: Vec<bool>,
  pub(crate) scan_crc_state: Option<u32>,
}

pub(crate) struct ResumeWrite<'a> {
  pub(crate) generation: u64,
  pub(crate) key0: &'a ObjKey,
  pub(crate) seq: u64,
  pub(crate) scan_off: u64,
  pub(crate) bad_mask: &'a [bool],
  pub(crate) skip_mask: &'a [bool],
  pub(crate) scan_crc_state: Option<u32>,
}

#[derive(Encode, Decode)]
struct WireResumeState {
  magic: [u8; 4],
  scan_off: u64,
  bad_mask: Vec<u8>,
  crc: u32,
  seq: u64,
  scan_crc_state: Option<u32>,
}

#[derive(Encode, Decode)]
struct WireResumeStateLegacy {
  magic: [u8; 4],
  scan_off: u64,
  bad_mask: Vec<u8>,
  crc: u32,
  seq: u64,
}

fn state_crc(scan_off: u64, seq: u64, bad_mask: &[u8], scan_crc_state: Option<u32>) -> u32 {
  let extra = if scan_crc_state.is_some() { 5 } else { 0 };
  let mut buf = Vec::with_capacity(16 + bad_mask.len() + extra);
  buf.extend_from_slice(&scan_off.to_le_bytes());
  buf.extend_from_slice(&seq.to_le_bytes());
  buf.extend_from_slice(bad_mask);
  if let Some(crc_state) = scan_crc_state {
    buf.push(1);
    buf.extend_from_slice(&crc_state.to_le_bytes());
  }
  crc32c(&buf)
}

impl HealResumeState {
  fn encode(&self) -> Vec<u8> {
    let bad_u8: Vec<u8> = self.bad_mask.iter().map(|&b| u8::from(b)).collect();
    let crc = state_crc(self.scan_off, self.seq, &bad_u8, self.scan_crc_state);
    icode::encode(&WireResumeState {
      magic: STATE_MAGIC,
      scan_off: self.scan_off,
      bad_mask: bad_u8,
      crc,
      seq: self.seq,
      scan_crc_state: self.scan_crc_state,
    })
  }

  fn decode(raw: &[u8], total: usize) -> Option<Self> {
    if let Ok(wire) = icode::decode::<WireResumeState>(raw) {
      if wire.magic != STATE_MAGIC || wire.bad_mask.len() != total {
        return None;
      }
      if state_crc(wire.scan_off, wire.seq, &wire.bad_mask, wire.scan_crc_state) != wire.crc {
        return None;
      }
      return Some(Self {
        scan_off: wire.scan_off,
        seq: wire.seq,
        bad_mask: wire.bad_mask.into_iter().map(|b| b != 0).collect(),
        scan_crc_state: wire.scan_crc_state,
      });
    }
    let legacy: WireResumeStateLegacy = icode::decode(raw).ok()?;
    if legacy.magic != STATE_MAGIC || legacy.bad_mask.len() != total {
      return None;
    }
    if state_crc(legacy.scan_off, legacy.seq, &legacy.bad_mask, None) != legacy.crc {
      return None;
    }
    Some(Self {
      scan_off: legacy.scan_off,
      seq: legacy.seq,
      bad_mask: legacy.bad_mask.into_iter().map(|b| b != 0).collect(),
      scan_crc_state: None,
    })
  }
}

pub(crate) fn obj_stage_prefix(generation: u64, key0: &ObjKey) -> String {
  format!("sys/heal/stage/{generation:016x}/obj/{}/", key0.as_str())
}

pub(crate) fn stage_key(
  generation: u64,
  target_idx: usize,
  key0: &ObjKey,
  off: u64,
) -> HealResult<ObjKey> {
  ObjKey::parse(&format!(
    "sys/heal/stage/{generation:016x}/obj/{}/{target_idx}/{off:016x}",
    key0.as_str()
  ))
  .map_err(obj_err)
}

fn state_key(generation: u64, key0: &ObjKey) -> HealResult<ObjKey> {
  ObjKey::parse(&format!(
    "sys/heal/stage/{generation:016x}/obj/{}/state",
    key0.as_str()
  ))
  .map_err(obj_err)
}

pub(crate) async fn list_drive_stage<S: ObjStore>(
  drive: &S,
  drive_idx: usize,
  generation: u64,
  shard_key_li: &[ObjKey],
  drive_bad: bool,
) -> HealResult<DriveProbe> {
  let mut probe = DriveProbe {
    raw_parts: Vec::new(),
    orphan_keys: Vec::new(),
    state_keys: Vec::new(),
  };
  if shard_key_li.is_empty() {
    return Ok(probe);
  }
  let obj_prefix = obj_stage_prefix(generation, &shard_key_li[0]);
  let prefix: Box<str> = obj_prefix.as_str().into();
  let mut cursor = None;
  loop {
    let req = ListPageReq {
      prefix: prefix.clone(),
      start_after: cursor,
      limit: 256,
    };
    let page = match drive.list_page(&req).await {
      Ok(p) => p,
      Err(ObjErr::NotFound | ObjErr::Corrupt { .. }) if drive_bad => return Ok(probe),
      Err(err) => return Err(obj_err(err)),
    };
    for m in page.item_li {
      let Some(rel) = m.key.as_str().strip_prefix(&obj_prefix) else {
        continue;
      };
      if rel == "state" {
        probe.state_keys.push((drive_idx, m.key));
        continue;
      }
      let Some((target_str, off_hex)) = rel.split_once('/') else {
        continue;
      };
      let Ok(target_idx) = target_str.parse::<usize>() else {
        continue;
      };
      if target_idx >= shard_key_li.len() || off_hex.contains('/') {
        continue;
      }
      if let Ok(off) = u64::from_str_radix(off_hex, 16)
        && m.size_byte > 0
      {
        probe.raw_parts.push(RawStagePart {
          target_idx,
          off,
          len: m.size_byte,
          host_idx: drive_idx,
          key: m.key,
        });
      } else {
        probe.orphan_keys.push((drive_idx, m.key));
      }
    }
    if !page.truncated || page.next_cursor.is_none() {
      break;
    }
    cursor = page.next_cursor;
  }
  Ok(probe)
}

pub(crate) async fn load_resume_state<S: ObjStore>(
  drive_li: &[S],
  state_keys: &[(usize, ObjKey)],
  bad: &mut [bool],
) -> HealResult<(u64, u64, Option<u32>)> {
  let mut decoded_li = Vec::with_capacity(state_keys.len());
  for (host_idx, key) in state_keys {
    match drive_li[*host_idx].get(key).await {
      Ok(obj) => {
        if let Some(st) = HealResumeState::decode(&obj.data, bad.len()) {
          decoded_li.push(st);
        }
      }
      Err(ObjErr::NotFound | ObjErr::Corrupt { .. }) => {}
      Err(err) => return Err(obj_err(err)),
    }
  }
  let Some(best_seq) = decoded_li.iter().map(|st| st.seq).max() else {
    return Ok((0, 0, None));
  };
  let mut max_scan_off = 0_u64;
  let mut best_crc_state: Option<u32> = None;
  let mut crc_conflict = false;
  for st in decoded_li {
    if st.seq != best_seq {
      continue;
    }
    if st.scan_off > max_scan_off {
      max_scan_off = st.scan_off;
      best_crc_state = st.scan_crc_state;
      crc_conflict = false;
    } else if st.scan_off == max_scan_off {
      match (best_crc_state, st.scan_crc_state) {
        (None, Some(c)) => best_crc_state = Some(c),
        (Some(a), Some(b)) if a != b => crc_conflict = true,
        _ => {}
      }
    }
    for (dst, &src) in bad.iter_mut().zip(&st.bad_mask) {
      *dst |= src;
    }
  }
  let scan_crc_state = (!crc_conflict).then_some(best_crc_state).flatten();
  Ok((max_scan_off, best_seq, scan_crc_state))
}

pub(crate) async fn persist_resume_state<S: ObjStore>(
  drive_li: &[S],
  req: ResumeWrite<'_>,
) -> HealResult<()> {
  let skey = state_key(req.generation, req.key0)?;
  let payload = HealResumeState {
    scan_off: req.scan_off,
    seq: req.seq,
    bad_mask: req.bad_mask.to_vec(),
    scan_crc_state: req.scan_crc_state,
  }
  .encode();
  let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
  let mut saved = 0_usize;
  let mut last_err: Option<HealErr> = None;
  for (idx, drive) in drive_li.iter().enumerate() {
    if req.bad_mask[idx] || req.skip_mask.get(idx).copied().unwrap_or(false) {
      continue;
    }
    match drive.put(&skey, &payload, cond.clone()).await {
      Ok(_) => {
        saved += 1;
      }
      Err(err) => last_err = Some(obj_err(err)),
    }
  }
  if saved > 0 {
    Ok(())
  } else {
    Err(last_err.unwrap_or(HealErr::Unrecoverable))
  }
}

fn is_lower_hex_16(s: &str) -> bool {
  s.len() == 16
    && s
      .bytes()
      .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn parse_stage_owner(raw: &str) -> Option<(u64, &str)> {
  let rest = raw.strip_prefix(STAGE_ROOT_PREFIX)?;
  let (gen_hex, rest) = rest.split_once("/obj/")?;
  if !is_lower_hex_16(gen_hex) {
    return None;
  }
  let gen_id = u64::from_str_radix(gen_hex, 16).ok()?;
  if let Some(key0) = rest.strip_suffix("/state") {
    return (!key0.is_empty()).then_some((gen_id, key0));
  }
  let (prefix, off_hex) = rest.rsplit_once('/')?;
  if !is_lower_hex_16(off_hex) {
    return None;
  }
  let (key0, target_str) = prefix.rsplit_once('/')?;
  if key0.is_empty() || target_str.is_empty() || !target_str.bytes().all(|b| b.is_ascii_digit()) {
    return None;
  }
  target_str.parse::<usize>().ok()?;
  Some((gen_id, key0))
}

/// Removes all staging chunks and resume state for a single `(generation, key0)` across online drives.
pub async fn purge_obj_stage<S: ObjStore>(
  drive_li: &[S],
  offline_mask: &[bool],
  generation: u64,
  key0: &ObjKey,
) -> HealResult<()> {
  let obj_prefix = obj_stage_prefix(generation, key0);
  let prefix: Box<str> = obj_prefix.as_str().into();
  let mut first_err: Option<HealErr> = None;
  for (idx, drive) in drive_li.iter().enumerate() {
    if offline_mask.get(idx).copied().unwrap_or(false) {
      continue;
    }
    let mut cursor = None;
    loop {
      let req = ListPageReq {
        prefix: prefix.clone(),
        start_after: cursor,
        limit: STAGE_SWEEP_MAX_PER_DRIVE,
      };
      let page = match drive.list_page(&req).await {
        Ok(p) => p,
        Err(ObjErr::NotFound) => break,
        Err(err) => {
          if first_err.is_none() {
            first_err = Some(obj_err(err));
          }
          break;
        }
      };
      for meta in &page.item_li {
        if let Err(err) = drive.delete(&meta.key, DeleteCond::any()).await
          && !matches!(err, ObjErr::NotFound)
          && first_err.is_none()
        {
          first_err = Some(HealErr::Obj(
            format!("stage purge failed for {}: {err}", meta.key.as_str()).into(),
          ));
        }
      }
      if !page.truncated || page.next_cursor.is_none() {
        break;
      }
      cursor = page.next_cursor;
    }
  }
  first_err.map_or(Ok(()), Err)
}

/// Sweeps up to `max_keys_per_drive` (capped at 256) staging keys per drive under `prefix`,
/// deleting malformed entries and entries for which `is_live_stage(gen, key0)` returns `Ok(false)`.
///
/// Returns `(deleted_count, next_cursor)` where `next_cursor` is the lexicographically smallest
/// truncation cursor across drives (or `None` when every drive finished).
pub async fn sweep_stale_stage<S, F, Fut>(
  drive_li: &[S],
  prefix: &str,
  start_after: Option<ListCursor>,
  max_keys_per_drive: usize,
  mut is_live_stage: F,
) -> HealResult<(usize, Option<ListCursor>)>
where
  S: ObjStore,
  F: FnMut(u64, &str) -> Fut,
  Fut: Future<Output = HealResult<bool>>,
{
  if !prefix.starts_with(STAGE_ROOT_PREFIX) {
    return Err(HealErr::Obj(
      "stage sweep prefix must start with sys/heal/stage/".into(),
    ));
  }
  let limit = max_keys_per_drive.clamp(1, STAGE_SWEEP_MAX_PER_DRIVE);
  let prefix_box: Box<str> = prefix.into();
  let mut live_cache: BTreeMap<(u64, Box<str>), bool> = BTreeMap::new();
  let mut deleted = 0_usize;
  let mut min_next: Option<ListCursor> = None;
  let mut first_err: Option<HealErr> = None;
  for drive in drive_li {
    let req = ListPageReq {
      prefix: prefix_box.clone(),
      start_after: start_after.clone(),
      limit,
    };
    let page = match drive.list_page(&req).await {
      Ok(p) => p,
      Err(ObjErr::NotFound) => continue,
      Err(err) => {
        if first_err.is_none() {
          first_err = Some(obj_err(err));
        }
        continue;
      }
    };
    for meta in &page.item_li {
      if !meta.key.as_str().starts_with(STAGE_ROOT_PREFIX) {
        continue;
      }
      let is_stale = match parse_stage_owner(meta.key.as_str()) {
        None => true,
        Some((gen_id, key0)) => {
          let cache_key = (gen_id, Box::<str>::from(key0));
          let live = if let Some(&cached) = live_cache.get(&cache_key) {
            cached
          } else {
            let checked = is_live_stage(gen_id, key0).await?;
            live_cache.insert(cache_key, checked);
            checked
          };
          !live
        }
      };
      if !is_stale {
        continue;
      }
      match drive.delete(&meta.key, DeleteCond::any()).await {
        Ok(true) => deleted = deleted.saturating_add(1),
        Ok(false) | Err(ObjErr::NotFound) => {}
        Err(err) if first_err.is_none() => {
          first_err = Some(HealErr::Obj(
            format!("stage sweep delete failed for {}: {err}", meta.key.as_str()).into(),
          ));
        }
        Err(_) => {}
      }
    }
    if page.truncated {
      let cand = page
        .next_cursor
        .or_else(|| page.item_li.last().map(|m| ListCursor::new(m.key.as_str())));
      min_next = match (min_next, cand) {
        (None, c) => c,
        (Some(a), Some(b)) => Some(if b.as_str() < a.as_str() { b } else { a }),
        (a, None) => a,
      };
    }
  }
  first_err.map_or(Ok((deleted, min_next)), Err)
}

pub(crate) async fn clear_resume_state<S: ObjStore>(
  drive_li: &[S],
  offline_mask: &[bool],
  generation: u64,
  key0: &ObjKey,
  state_keys: &[(usize, ObjKey)],
) -> HealResult<()> {
  let mut first_err: Option<HealErr> = None;
  for (host_idx, key) in state_keys {
    if offline_mask.get(*host_idx).copied().unwrap_or(false) {
      continue;
    }
    if let Err(err) = drive_li[*host_idx].delete(key, DeleteCond::any()).await
      && !matches!(err, ObjErr::NotFound)
      && first_err.is_none()
    {
      first_err = Some(HealErr::Obj(
        format!("state cleanup failed for {}: {err}", key.as_str()).into(),
      ));
    }
  }
  if let Ok(skey) = state_key(generation, key0) {
    for (host_idx, drive) in drive_li.iter().enumerate() {
      if offline_mask.get(host_idx).copied().unwrap_or(false)
        || state_keys.iter().any(|(d, k)| *d == host_idx && k == &skey)
      {
        continue;
      }
      match drive.delete(&skey, DeleteCond::any()).await {
        Ok(_) | Err(ObjErr::NotFound) => {}
        Err(err) if first_err.is_none() => {
          first_err = Some(HealErr::Obj(
            format!("state cleanup failed for {}: {err}", skey.as_str()).into(),
          ));
        }
        Err(_) => {}
      }
    }
  }
  first_err.map_or(Ok(()), Err)
}

pub(crate) fn partition_staged_parts(
  total: usize,
  bad_mask: &[bool],
  offline_mask: &[bool],
  raw_parts: Vec<RawStagePart>,
  mut orphan_keys: Vec<DriveKeyPair>,
) -> StagedPartition {
  let mut by_target: Vec<Vec<RawStagePart>> = (0..total).map(|_| Vec::new()).collect();
  for part in raw_parts {
    if !bad_mask[part.target_idx] {
      orphan_keys.push((part.host_idx, part.key));
    } else if bad_mask[part.host_idx]
      || offline_mask.get(part.host_idx).copied().unwrap_or(false)
      || part.host_idx == part.target_idx
    {
      // Any staging remnant left on a damaged, offline, or target drive itself is treated as an orphan.
      orphan_keys.push((part.host_idx, part.key));
    } else {
      by_target[part.target_idx].push(part);
    }
  }
  let mut active = Vec::with_capacity(total);
  for mut list in by_target {
    list.sort_by_key(|p| (p.off, p.host_idx));
    let (mut contiguous, mut expected) = (Vec::new(), 0_u64);
    for p in list {
      if p.off == expected {
        expected = expected.saturating_add(p.len);
        contiguous.push(StagedPart {
          off: p.off,
          len: p.len,
          host_idx: p.host_idx,
          key: p.key,
        });
      } else {
        orphan_keys.push((p.host_idx, p.key));
      }
    }
    active.push((contiguous, expected));
  }
  (active, orphan_keys)
}

pub(crate) async fn delete_key_pairs<S: ObjStore>(
  drive_li: &[S],
  bad_mask: &[bool],
  pairs: &[(usize, ObjKey)],
) -> HealResult<()> {
  let mut first_err: Option<HealErr> = None;
  for (host_idx, pkey) in pairs {
    if let Err(err) = drive_li[*host_idx].delete(pkey, DeleteCond::any()).await
      && !bad_mask[*host_idx]
      && !matches!(err, ObjErr::NotFound)
      && first_err.is_none()
    {
      first_err = Some(HealErr::Obj(
        format!("stage cleanup failed for {}: {err}", pkey.as_str()).into(),
      ));
    }
  }
  first_err.map_or(Ok(()), Err)
}

pub(crate) async fn delete_staged_parts<S: ObjStore>(
  drive_li: &[S],
  offline_mask: &[bool],
  parts: &[StagedPart],
) -> HealResult<()> {
  let mut first_err: Option<HealErr> = None;
  for part in parts {
    if offline_mask.get(part.host_idx).copied().unwrap_or(false) {
      continue;
    }
    if let Err(err) = drive_li[part.host_idx]
      .delete(&part.key, DeleteCond::any())
      .await
      && !matches!(err, ObjErr::NotFound)
      && first_err.is_none()
    {
      first_err = Some(HealErr::Obj(
        format!("stage cleanup failed for {}: {err}", part.key.as_str()).into(),
      ));
    }
  }
  first_err.map_or(Ok(()), Err)
}

/// Writes one staging chunk only to healthy non-target spare drives (`spare_idx != target_idx`).
pub(crate) async fn put_isolated_stage_chunk<S: ObjStore>(
  drive_li: &[S],
  bad_mask: &[bool],
  target_idx: usize,
  preferred_spare: Option<usize>,
  key: &ObjKey,
  chunk: &[u8],
) -> HealResult<usize> {
  let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
  let mut last_err: Option<HealErr> = None;
  if let Some(pref) = preferred_spare
    && pref != target_idx
    && !bad_mask[pref]
  {
    match drive_li[pref].put(key, chunk, cond.clone()).await {
      Ok(_) => return Ok(pref),
      Err(err) => last_err = Some(obj_err(err)),
    }
  }
  for (idx, drive) in drive_li.iter().enumerate().rev() {
    if idx == target_idx || bad_mask[idx] || preferred_spare == Some(idx) {
      continue;
    }
    match drive.put(key, chunk, cond.clone()).await {
      Ok(_) => return Ok(idx),
      Err(err) => last_err = Some(obj_err(err)),
    }
  }
  Err(last_err.unwrap_or(HealErr::Unrecoverable))
}
