//! Bounded-concurrency WAL segment wave reader and sequence continuity check for CDC polling.

use core::cell::RefCell;

use anydb_kv_lsm::{LsmEngine, WalWindowMeta};
use anydb_spi_kv::KvErr;
use anydb_spi_obj::ObjStore;
use hio_exec::join_wave;
use hio_trait::FsExtDriver;
use hlc_clock::HlcTs;

use super::{
  CdcPollErr,
  decode::summarize_wal_records,
  intent::{DecodedWalSegMap, ShardWalCdcCache, WalSegSummary},
};
use crate::participant::map_lsm_err;

const WAL_READ_WAVE_CHUNK: usize = 32;
const WAL_READ_CONCURRENCY: usize = 8;

pub(super) struct WaveReadCtx<'a, O: ObjStore, D: FsExtDriver> {
  pub(super) engine: &'a LsmEngine<O, D>,
  pub(super) cache: &'a RefCell<ShardWalCdcCache>,
  pub(super) meta: &'a WalWindowMeta,
  pub(super) after_ts: HlcTs,
  pub(super) need_intent_track: bool,
  pub(super) current_intent_seq: u64,
}

pub(super) struct WaveReadOut {
  pub(super) newly_read_summaries: Vec<WalSegSummary>,
  pub(super) newly_read_segs: DecodedWalSegMap,
  pub(super) has_prefix_gap: bool,
  pub(super) sealed_seg_read_missed: bool,
}

pub(super) fn check_seg_continuity<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  prev_last_seq: Option<u64>,
  first_seq: u64,
) -> Result<bool, CdcPollErr> {
  let Some(prev) = prev_last_seq else {
    return Ok(false);
  };
  let expected = prev.saturating_add(1);
  if first_seq > expected {
    if first_seq <= engine.low_watermark_seq().max(1) {
      return Ok(true);
    }
    return Err(CdcPollErr::Kv(KvErr::Internal(
      format!("wal sequence gap during cdc poll: expected {expected}, actual {first_seq}").into(),
    )));
  }
  Ok(false)
}

pub(super) async fn read_missing_wal_wave<O: ObjStore, D: FsExtDriver>(
  ctx: &WaveReadCtx<'_, O, D>,
  scan_start: usize,
  missing_indices: &[usize],
  slots: &mut [Option<WalSegSummary>],
  out: &mut WaveReadOut,
  push_summaries: bool,
) -> Result<(), CdcPollErr> {
  for chunk in missing_indices.chunks(WAL_READ_WAVE_CHUNK) {
    let futs = chunk.iter().map(|&rel_idx| {
      let (first_seq, ref obj_key) = ctx.meta.sealed_seg_li[scan_start + rel_idx];
      ctx.engine.read_wal_segment(first_seq, obj_key)
    });
    let res_li = join_wave(futs, WAL_READ_CONCURRENCY).await;
    let mut batch: Vec<WalSegSummary> = Vec::with_capacity(chunk.len());
    let mut first_err: Option<CdcPollErr> = None;
    for (&rel_idx, res) in chunk.iter().zip(res_li) {
      let first_seq = ctx.meta.sealed_seg_li[scan_start + rel_idx].0;
      match res {
        Err(e) => {
          if first_err.is_none() {
            first_err = Some(CdcPollErr::Kv(map_lsm_err(e)));
          }
        }
        Ok(None) => {
          out.has_prefix_gap = true;
          out.sealed_seg_read_missed = true;
        }
        Ok(Some(rec_li)) => {
          let s = summarize_wal_records(first_seq, &rec_li, ctx.meta.min_retained_seq);
          slots[rel_idx] = Some(s);
          batch.push(s);
          if push_summaries {
            out.newly_read_summaries.push(s);
          }
          if s.max_ts.is_some_and(|m| m >= ctx.after_ts)
            || (ctx.need_intent_track && s.last_seq > ctx.current_intent_seq)
          {
            out.newly_read_segs.insert(first_seq, (s.last_seq, rec_li));
          }
        }
      }
    }
    if !batch.is_empty() {
      ctx.cache.borrow_mut().record_staged_summaries(&batch);
    }
    if let Some(err) = first_err {
      return Err(err);
    }
  }
  Ok(())
}
