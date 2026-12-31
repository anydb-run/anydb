//! Borrowed subset probing for silent-corruption recovery in EC chunks.

use anydb_spi_obj::{ObjErr, ObjStore};
use crc32c_simd::crc32c;
use ec_stripe::EcErr;

use super::MAX_SUBSET_TRIALS;
use crate::{
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::find_valid_k_subset,
  io::ReadTarget,
  types::{ChunkMeta, PoolCodec},
};

/// Reusable scratch space for subset trials and excluded-drive probing.
///
/// Probing moves present shard buffers between the caller slots and `work_li`
/// without cloning their payloads, so each trial only touches index arrays and
/// slot handles.
pub(super) struct SubsetProbe {
  work_li: Vec<Option<Vec<u8>>>,
  idx_li: Vec<usize>,
  mask_li: Vec<bool>,
}

impl SubsetProbe {
  pub(super) fn new(slots: usize, quorum: usize) -> Self {
    Self {
      work_li: vec![None; slots],
      idx_li: Vec::with_capacity(quorum),
      mask_li: vec![false; slots],
    }
  }
}

fn try_reconstruct_verified_subset(
  codec: &PoolCodec,
  shard_li: &mut [Option<Vec<u8>>],
  work_li: &mut [Option<Vec<u8>>],
  subset: &[usize],
  stored_len: usize,
  expected: u32,
) -> PoolResult<Vec<u8>> {
  if let PoolCodec::Direct { .. } = codec {
    let idx = subset.first().copied().unwrap_or(0);
    let Some(buf) = shard_li.get(idx).and_then(Option::as_deref) else {
      return Err(PoolErr::Ec(EcErr::TooManyMissing {
        missing: 1,
        max_parity: 0,
      }));
    };
    if buf.len() != stored_len {
      return Err(PoolErr::Ec(EcErr::ShardLenMismatch));
    }
    let actual = crc32c(buf);
    if actual != expected {
      return Err(PoolErr::Obj(ObjErr::Corrupt { expected, actual }));
    }
    return Ok(buf.to_vec());
  }
  work_li.iter_mut().for_each(|slot| *slot = None);
  for &idx in subset {
    work_li[idx] = shard_li[idx].take();
  }
  let res = codec.reconstruct_data(work_li, stored_len);
  for &idx in subset {
    shard_li[idx] = work_li[idx].take();
  }
  work_li.iter_mut().for_each(|slot| *slot = None);
  let data = res?;
  let actual = crc32c(&data);
  if actual != expected {
    return Err(PoolErr::Obj(ObjErr::Corrupt { expected, actual }));
  }
  Ok(data)
}

/// Context for probing and verifying a reconstructed `quorum` shard subset.
pub(super) struct VerifiedSubsetReq<'a> {
  pub(super) codec: &'a PoolCodec,
  pub(super) present: &'a [usize],
  pub(super) quorum: usize,
  pub(super) init_err: PoolErr,
  pub(super) stored_len: usize,
  pub(super) expected: u32,
}

/// Finds the first verified `quorum` subset using a borrowed index slice.
pub(super) fn find_verified_subset(
  req: VerifiedSubsetReq<'_>,
  shard_li: &mut [Option<Vec<u8>>],
  probe: &mut SubsetProbe,
) -> PoolResult<(Vec<u8>, Vec<usize>)> {
  let VerifiedSubsetReq {
    codec,
    present,
    quorum,
    init_err,
    stored_len,
    expected,
  } = req;
  let SubsetProbe { work_li, .. } = probe;
  let work_li = work_li.as_mut_slice();
  find_valid_k_subset(present, quorum, MAX_SUBSET_TRIALS, init_err, move |sub| {
    try_reconstruct_verified_subset(
      codec,
      &mut *shard_li,
      &mut *work_li,
      sub,
      stored_len,
      expected,
    )
  })
}

/// Borrowed subset selection and chunk metadata for excluded-drive probing.
#[derive(Clone, Copy)]
pub(super) struct ExcludeProbeReq<'a> {
  pub(super) present: &'a [usize],
  pub(super) chosen: &'a [usize],
  pub(super) chunk: ChunkMeta,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Probes each present-but-unselected shard to identify silently corrupted drives.
  ///
  /// Every probe reuses the caller's scratch index/mask arrays and moves shard
  /// buffers in and out of `work_li` without deep cloning them.
  pub(super) fn flag_corrupt_excluded_drives(
    &self,
    target: &ReadTarget<B>,
    shard_li: &mut [Option<Vec<u8>>],
    req: ExcludeProbeReq<'_>,
    probe: &mut SubsetProbe,
  ) -> bool {
    let ExcludeProbeReq {
      present,
      chosen,
      chunk,
    } = req;
    if chosen.is_empty() || present.len() <= chosen.len() {
      return false;
    }
    let mut found_corrupt = false;
    let SubsetProbe {
      work_li,
      idx_li,
      mask_li,
    } = probe;
    mask_li.fill(false);
    for &idx in chosen {
      mask_li[idx] = true;
    }
    idx_li.clear();
    idx_li.extend_from_slice(chosen);
    for &bad_idx in present {
      if mask_li[bad_idx] {
        continue;
      }
      idx_li[0] = bad_idx;
      if try_reconstruct_verified_subset(
        &target.codec,
        shard_li,
        work_li.as_mut_slice(),
        idx_li.as_slice(),
        chunk.stored_len as usize,
        chunk.stored_crc32c,
      )
      .is_err()
      {
        found_corrupt = true;
        if let Some(ep) = target
          .drive_li
          .get(bad_idx)
          .and_then(|(ep, d)| d.as_ref().map(|_| ep.as_ref()))
          .or_else(|| {
            target
              .fallback_li
              .get(bad_idx)
              .and_then(|(ep, d)| d.as_ref().map(|_| ep.as_ref()))
          })
        {
          self.record_drive_corrupt(ep);
        }
      }
    }
    found_corrupt
  }
}
