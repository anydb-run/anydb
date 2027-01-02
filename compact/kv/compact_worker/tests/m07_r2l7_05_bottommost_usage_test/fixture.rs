//! Synthetic deterministic SST builders and expected bottommost usage calculators.

use std::collections::BTreeMap;

use anydb_kv_compact_worker::{
  SpaceEntryKind, SpaceKey, SpaceUsageDelta, decode_ord_space_key, encode_ord_space_key,
};
use anydb_kv_format::{EntryKind, SstBuilder};
use anydb_spi_compact::SstId;
use anydb_spi_type::KeyspaceId;

use super::ErrCtx;

pub(super) struct BuiltSst {
  pub(super) id: SstId,
  pub(super) bytes: Vec<u8>,
  pub(super) min_key: Vec<u8>,
  pub(super) max_key: Vec<u8>,
  pub(super) entry_cnt: u64,
}

/// Deterministic per-entry seed: identical `(way, space, entry)` always yields the same stream.
fn entry_seed(way: u64, sk: u8, org: u64, sid: u64, i: u32) -> u64 {
  let h = way ^ (u64::from(sk) << 56) ^ (u64::from(i) << 32);
  let h = (h ^ org.wrapping_mul(0x9e37_79b9_7f4a_7c15)).rotate_left(23);
  (h ^ sid.wrapping_mul(0xbf58_476d_1ce4_e5b9)).rotate_left(41)
}

/// Deterministic `SplitMix64` byte stream: incompressible enough that default `SstBuilder`
/// block compression cannot shrink the SST below its raw KV size.
fn pseudo_random_val(mut state: u64, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len + 8);
  while out.len() < len {
    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
    let mut z = state;
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^= z >> 31;
    out.extend_from_slice(&z.to_le_bytes());
  }
  out.truncate(len);
  out
}

pub(super) fn build_space_sst(
  way: u64,
  spaces: &[(u8, u64, u64)],
  ks: Option<KeyspaceId>,
  row_cnt: u32,
  val_len: usize,
  live: &mut BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<BuiltSst, String> {
  let mut rows: Vec<(Vec<u8>, EntryKind, Vec<u8>)> = Vec::new();
  for &(sk, org, sid) in spaces {
    for i in 0..row_cnt {
      let kind = if i.is_multiple_of(8) {
        SpaceEntryKind::Meta
      } else {
        SpaceEntryKind::Data
      };
      let key = encode_ord_space_key(sk, org, sid, kind, format!("r:{i:04}").as_bytes());
      let del = (i + way as u32).is_multiple_of(5);
      let val = pseudo_random_val(entry_seed(way, sk, org, sid, i), val_len);
      live.insert(key.clone(), (!del).then_some(val.clone()));
      let (ek, val) = if del {
        (EntryKind::Delete, Vec::new())
      } else {
        (EntryKind::Put, val)
      };
      rows.push((key, ek, val));
    }
  }
  if let Some(ks) = ks {
    for j in 0_u32..24 {
      let mut key = ks.prefix_bytes().to_vec();
      key.extend_from_slice(format!("k:{j:03}").as_bytes());
      let del = (j + way as u32).is_multiple_of(6);
      let val = pseudo_random_val(entry_seed(way, b'x', 0, u64::from(j), 0), val_len / 2 + 1);
      live.insert(key.clone(), (!del).then_some(val.clone()));
      let (ek, val) = if del {
        (EntryKind::Delete, Vec::new())
      } else {
        (EntryKind::Put, val)
      };
      rows.push((key, ek, val));
    }
  }
  rows.sort_by(|a, b| a.0.cmp(&b.0));
  let min_key = rows.first().ok_or("empty sst")?.0.clone();
  let max_key = rows.last().ok_or("empty sst")?.0.clone();
  let entry_cnt = rows.len() as u64;
  let mut builder = SstBuilder::new(4096).with_level(0).ctx("builder")?;
  for (k, ek, v) in rows {
    builder.push(&k, ek, &v).ctx("push")?;
  }
  let built = builder.finish().ctx("finish")?;
  Ok(BuiltSst {
    id: SstId(way),
    bytes: built.bytes,
    min_key,
    max_key,
    entry_cnt,
  })
}

pub(super) fn expected_usage(
  live: &BTreeMap<Vec<u8>, Option<Vec<u8>>>,
) -> Result<BTreeMap<SpaceKey, SpaceUsageDelta>, String> {
  let mut expected: BTreeMap<SpaceKey, SpaceUsageDelta> = BTreeMap::new();
  for (k, opt_v) in live {
    let Some(v) = opt_v else {
      continue;
    };
    let (sk, kind) = if k.first() == Some(&b'x') {
      let raw: [u8; 4] = k
        .get(..4)
        .and_then(|s| s.try_into().ok())
        .ok_or("short keyspace key")?;
      let [_, b1, b2, b3] = raw;
      (
        SpaceKey {
          space_kind: b'x',
          org_id: 0,
          space_id: u64::from(u32::from_be_bytes([0, b1, b2, b3])),
        },
        SpaceEntryKind::Data,
      )
    } else {
      decode_ord_space_key(k).ok_or("unclassified live key")?
    };
    let entry = expected.entry(sk).or_insert(SpaceUsageDelta {
      space: sk,
      data_byte: 0,
      meta_byte: 0,
      obj_cnt: 0,
    });
    let sz = (k.len() + v.len()) as u64;
    match kind {
      SpaceEntryKind::Data => {
        entry.data_byte += sz;
        entry.obj_cnt += 1;
      }
      SpaceEntryKind::Meta => entry.meta_byte += sz,
    }
  }
  Ok(expected)
}
