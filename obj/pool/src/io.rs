//! Erasure-coded object I/O: shared read/write plan structs, codec, metadata, and write pipeline.

mod codec;
mod meta;
mod pack_stream;
mod pack_unary;
mod pipeline;
mod shard_dispatch;
mod stripe_queue;
mod tail;
mod write;

use std::rc::Rc;

use anydb_spi_obj::{Checksum, CodecKind, ObjKey, ObjMeta, PutCond};
use anydb_spi_type::Epoch;
pub(crate) use codec::{shard_len_within_small_limit, to_tier_codec, verify_chunk_crc_and_raw_len};
use ec_stripe::StripePlan;
use hio_sync::KeySlotGuard;
pub(crate) use pack_stream::COMPACT_UNARY_INLINE_CAP;
pub(crate) use pack_unary::{PreencodedPackCommit, ShardSliceEncoder, UnaryPackChunkWriter};
pub(crate) use pipeline::{
  ChunkSlot, WRITE_PIPELINE_WINDOW, drain_chunk_window, pull_while_driving,
};
pub use pipeline::{LocalShardPool, ShardSlab};

use crate::{
  cluster::{DriveSnapshot, WriteTarget},
  commit::CatalogBase,
  hedged::TailCancelToken,
  types::{ChunkMeta, ObjLocator, PoolCodec, WriteDurabilityPlan},
};

pub(crate) struct PreparedCasWrite<B> {
  pub(crate) epoch: Epoch,
  pub(crate) base: CatalogBase,
  pub(crate) slot: KeySlotGuard,
  pub(crate) target: WriteTarget,
  pub(crate) new_ver: u64,
  pub(crate) durability: WriteDurabilityPlan,
  pub(crate) drive_li: DriveSnapshot<B>,
  pub(crate) tail_cancel: Rc<TailCancelToken>,
}

pub(crate) struct CasCommitInput {
  pub(crate) cond: PutCond,
  pub(crate) base: CatalogBase,
  pub(crate) slot: KeySlotGuard,
  pub(crate) target: WriteTarget,
  pub(crate) orig_len: u64,
  pub(crate) etag: u64,
  pub(crate) content_digest: [u8; 16],
  pub(crate) checksum: Checksum,
  pub(crate) epoch: Epoch,
  pub(crate) new_ver: u64,
  pub(crate) obj_codec: CodecKind,
  pub(crate) obj_high_entropy: bool,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) pack_needle_bytes: Option<u64>,
  pub(crate) inline_data: Option<Vec<u8>>,
  pub(crate) abandoned_inflight: bool,
}

pub(crate) struct ChunkWriteOut {
  pub(crate) meta: ChunkMeta,
  pub(crate) raw_crc32c: u32,
  pub(crate) all_written: bool,
  pub(crate) margin: u8,
  pub(crate) abandoned_inflight: bool,
}

pub(crate) struct ChunkWriteReq<'a> {
  pub(crate) chunk_idx: usize,
  pub(crate) raw_chunk: &'a [u8],
  pub(crate) cond: &'a PutCond,
  pub(crate) precomputed_crc32c: Option<u32>,
}

pub(crate) struct ChunkWriteOwnedReq<'a> {
  pub(crate) chunk_idx: usize,
  pub(crate) raw_chunk: Vec<u8>,
  pub(crate) cond: &'a PutCond,
  pub(crate) precomputed_crc32c: Option<u32>,
}

/// Options controlling conditional CAS placement for [`crate::PoolCluster::put_ec_cas`].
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

/// Minimal contiguous physical byte span read once from one data shard for a range request.
pub(crate) struct MergedShardSpan {
  pub(crate) shard_idx: usize,
  pub(crate) off: u64,
  pub(crate) len: usize,
}

/// Folds every stripe slice per data shard into `[min_off, max_end)`.
///
/// A single physical frame read then serves all stripes touching the requested
/// range, so each intersected shard frame is verified at most once.
pub(crate) fn merge_shard_spans(plan_li: &[StripePlan]) -> Vec<MergedShardSpan> {
  let mut spans: Vec<MergedShardSpan> = Vec::new();
  for plan in plan_li {
    for slice in &plan.slice_li {
      let slice_end = slice.shard_off + slice.len as u64;
      let Some(span) = spans.iter_mut().find(|s| s.shard_idx == slice.shard_idx) else {
        spans.push(MergedShardSpan {
          shard_idx: slice.shard_idx,
          off: slice.shard_off,
          len: slice.len,
        });
        continue;
      };
      let span_end = span.off + span.len as u64;
      let new_off = span.off.min(slice.shard_off);
      let new_end = span_end.max(slice_end);
      span.off = new_off;
      span.len = (new_end - new_off) as usize;
    }
  }
  spans.sort_unstable_by_key(|s| s.shard_idx);
  spans
}

/// Copies one stripe plan's slices out of the merged per-shard buffers into `out`.
///
/// Returns `false` when any slice's data shard is missing from `merged`, leaving the
/// caller to rebuild that stripe; partial writes are overwritten by the caller.
pub(crate) fn copy_plan_slices(
  plan: &StripePlan,
  merged: &[Option<Vec<u8>>],
  span_off: &[u64],
  out: &mut [u8],
) -> bool {
  for slice in &plan.slice_li {
    let Some(buf) = merged[slice.shard_idx].as_deref() else {
      return false;
    };
    let src = (slice.shard_off - span_off[slice.shard_idx]) as usize;
    out[slice.out_off..slice.out_off + slice.len].copy_from_slice(&buf[src..src + slice.len]);
  }
  true
}
