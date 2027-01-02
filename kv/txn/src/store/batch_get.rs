//! Batched MVCC point reads sharing per-shard `LevelView` / `MemTable` pins and SST caches.

use std::collections::BTreeMap;

use anydb_kv_lsm::PrefixScanReq;
use anydb_spi_kv::{KvErr, KvResult, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use hio_exec::cold_stack;
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{LsmKvStore, txn::BufferedWrite};
use crate::{
  mvcc::{
    MvccKeyBuf, decode_intent_key_slice, decode_mvcc_key_slice, decode_mvcc_val, is_meta_key,
  },
  participant::map_lsm_err,
  participant_codec::decode_intent_record_with_flag,
};

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  pub(super) async fn txn_batch_get_with_overlay(
    &self,
    buf: &BTreeMap<Vec<u8>, BufferedWrite>,
    key_li: &[&[u8]],
    read_ts: HlcTs,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    if let &[key] = key_li {
      if let Some(staged) = buf.get(key) {
        return Ok(vec![match &staged.op {
          WriteOp::Put(val) => Some(val.clone()),
          WriteOp::Delete => None,
        }]);
      }
      return Ok(vec![cold_stack(self.get_at(key, read_ts)).await?]);
    }
    let mut out = vec![None; key_li.len()];
    let mut miss_li: Vec<(usize, &[u8])> = Vec::with_capacity(key_li.len());
    for (idx, key) in key_li.iter().enumerate() {
      if let Some(staged) = buf.get(*key) {
        out[idx] = match &staged.op {
          WriteOp::Put(val) => Some(val.clone()),
          WriteOp::Delete => None,
        };
      } else {
        miss_li.push((idx, *key));
      }
    }
    cold_stack(self.batch_get_indexed_at(&miss_li, read_ts, &mut out)).await?;
    Ok(out)
  }

  pub(super) async fn batch_get_indexed_at(
    &self,
    items: &[(usize, &[u8])],
    read_ts: HlcTs,
    out: &mut [Option<Vec<u8>>],
  ) -> KvResult<()> {
    if items.is_empty() {
      return Ok(());
    }
    if let &[(slot_idx, key)] = items {
      out[slot_idx] = self.get_at(key, read_ts).await?;
      return Ok(());
    }

    let shard_cnt = self.shared.shard_li.len();
    let mut by_shard: Vec<Vec<(usize, &[u8])>> = vec![Vec::new(); shard_cnt];
    for &(slot_idx, key) in items {
      let shard_idx = self.shard_for(key)?;
      by_shard[shard_idx].push((slot_idx, key));
    }

    for (shard_idx, shard_items) in by_shard.into_iter().enumerate() {
      if shard_items.is_empty() {
        continue;
      }
      if let &[(slot_idx, key)] = shard_items.as_slice() {
        out[slot_idx] = self.get_at(key, read_ts).await?;
        continue;
      }
      let shard = &self.shared.shard_li[shard_idx];
      let bounds: Vec<(MvccKeyBuf, MvccKeyBuf)> = shard_items
        .iter()
        .map(|&(_, key)| (MvccKeyBuf::user_prefix(key), MvccKeyBuf::user_end(key)))
        .collect();
      let reqs: Vec<PrefixScanReq<'_>> = shard_items
        .iter()
        .zip(&bounds)
        .map(|(&(_, key), (start, end))| PrefixScanReq {
          prefix: key,
          seek_start: start.as_slice(),
          range_end: end.as_slice(),
        })
        .collect();
      let rows_li = cold_stack(shard.batch_scan_latest_by_prefix(&reqs, 2))
        .await
        .map_err(map_lsm_err)?;
      if rows_li.len() != shard_items.len() {
        return Err(KvErr::Internal(Box::from("batch scan count mismatch")));
      }

      for (&(slot_idx, key), rows) in shard_items.iter().zip(rows_li) {
        let mut iter = rows.into_iter();
        let Some((k0, v0)) = iter.next() else {
          out[slot_idx] = None;
          continue;
        };
        let data_row = if is_meta_key(&k0) {
          if decode_intent_key_slice(&k0) == Some(key) {
            let (intent, _) = decode_intent_record_with_flag(&v0)?;
            if intent.start_ts <= read_ts {
              out[slot_idx] = self.get_at(key, read_ts).await?;
              continue;
            }
          }
          iter.next()
        } else {
          Some((k0, v0))
        };
        let Some((raw_k, mut raw_v)) = data_row else {
          // A 2-row window filled entirely by meta/newer-intent rows falls back to full scan.
          out[slot_idx] = self.get_at(key, read_ts).await?;
          continue;
        };
        let Some((uk, ver_ts)) = decode_mvcc_key_slice(&raw_k) else {
          out[slot_idx] = self.get_at(key, read_ts).await?;
          continue;
        };
        if uk != key {
          out[slot_idx] = None;
          continue;
        }
        if ver_ts <= read_ts {
          let val_len = match decode_mvcc_val(&raw_v) {
            Some(Some(val)) => Some(val.len()),
            Some(None) => None,
            None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
          };
          out[slot_idx] = val_len.map(|len| {
            raw_v.truncate(len);
            raw_v
          });
        } else {
          out[slot_idx] = self.get_at(key, read_ts).await?;
        }
      }
    }
    Ok(())
  }
}
