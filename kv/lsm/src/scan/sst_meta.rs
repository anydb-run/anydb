//! Shared SST filter/index metadata loading, leaf entry collection, and block decoding.

use core::cmp::Ordering;

use anydb_kv_format::{BlockHandle, DataBlock, EntryKind, FilterKeyDomain, SstIndexRef, SstMeta};
use anydb_spi_cache::{BlockCache, BlockKind};
use anydb_spi_obj::{ObjKey, ObjStore};

use super::{DecodedEntry, coalesce::fetch_coalesced_meta};
use crate::{
  engine::LsmEngine,
  error::{LsmErr, LsmResult},
  keys::compare_domain_keys,
  read::BlockSlice,
};

pub(super) type LeafBlockBound = (BlockHandle, Vec<u8>, Vec<u8>);

pub(super) fn decode_filtered_block(
  domain: FilterKeyDomain,
  block: &DataBlock,
  range: (&[u8], &[u8]),
  reverse: bool,
  limit: usize,
) -> LsmResult<(Vec<DecodedEntry>, Option<Vec<u8>>)> {
  let (start, end) = range;
  let mut cursor = if start.is_empty() {
    block.cursor()
  } else {
    block.seek_with_cmp(start, |a, b| domain.cmp_keys(a, b))
  };
  let cap = if reverse { usize::MAX } else { limit.max(1) };
  let mut out = if cap < usize::MAX {
    Vec::with_capacity(cap.min(64))
  } else {
    Vec::new()
  };
  while cursor.valid() {
    let (key, kind, val) = cursor.entry()?;
    if !start.is_empty() && compare_domain_keys(domain, key, start) == Ordering::Less {
      if !cursor.advance() {
        break;
      }
      continue;
    }
    if !end.is_empty() && compare_domain_keys(domain, key, end) != Ordering::Less {
      break;
    }
    if out.len() >= cap {
      return Ok((out, Some(key.to_vec())));
    }
    let val = match kind {
      EntryKind::Put => Some(val.to_vec()),
      EntryKind::Delete => None,
    };
    out.push((key.to_vec(), val));
    if !cursor.advance() {
      break;
    }
  }
  if reverse {
    out.reverse();
  }
  Ok((out, None))
}

pub(super) fn collect_leaf_entries(
  domain: FilterKeyDomain,
  index: &SstIndexRef<'_>,
  start: &[u8],
  end: &[u8],
  out: &mut Vec<LeafBlockBound>,
) -> LsmResult<()> {
  let mut cursor = if start.is_empty() {
    index.cursor()
  } else {
    index.seek_with_cmp(start, |a, b| domain.cmp_keys(a, b))
  };
  let mut prev_sep = out
    .last()
    .map(|(_, _, sep)| sep.clone())
    .unwrap_or_else(|| start.to_vec());
  let mut prev_ge_end = out.last().is_some_and(|(_, _, sep)| {
    !end.is_empty() && compare_domain_keys(domain, sep.as_slice(), end) != Ordering::Less
  });

  while cursor.valid() {
    if prev_ge_end {
      break;
    }
    let (sep_key, handle) = cursor.entry()?;
    let sep_vec = sep_key.to_vec();
    out.push((handle, prev_sep, sep_vec.clone()));
    prev_ge_end = !end.is_empty() && compare_domain_keys(domain, sep_key, end) != Ordering::Less;
    prev_sep = sep_vec;
    if !cursor.advance() {
      break;
    }
  }
  Ok(())
}

/// Loads the SST filter and root index blocks via tail-meta shortcut or coalesced metadata fetch.
pub(super) async fn fetch_sst_filter_index<O: ObjStore, D, C: BlockCache>(
  engine: &LsmEngine<O, D, C>,
  obj_key: &ObjKey,
  meta: &SstMeta,
) -> LsmResult<(BlockSlice<C::Block>, BlockSlice<C::Block>)> {
  let (footer, tail_meta) = engine.fetch_footer(obj_key, meta).await?;
  let mut filter_raw: Option<BlockSlice<C::Block>> = tail_meta.filter;
  let mut index_raw: Option<BlockSlice<C::Block>> = tail_meta.index;
  if filter_raw.is_none() || index_raw.is_none() {
    let mut meta_reqs: Vec<(usize, BlockHandle, BlockKind)> = Vec::with_capacity(2);
    if filter_raw.is_none() {
      meta_reqs.push((
        0_usize,
        BlockHandle {
          off: footer.filter_off,
          len: footer.filter_len,
        },
        BlockKind::Filter,
      ));
    }
    if index_raw.is_none() {
      meta_reqs.push((
        1_usize,
        BlockHandle {
          off: footer.index_off,
          len: footer.index_len,
        },
        BlockKind::Index,
      ));
    }
    let mut meta_blocks = fetch_coalesced_meta(engine, obj_key, meta.sst_id, &meta_reqs).await?;
    if filter_raw.is_none() {
      filter_raw = meta_blocks.remove(&0);
    }
    if index_raw.is_none() {
      index_raw = meta_blocks.remove(&1);
    }
  }
  let filter_raw =
    filter_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST filter block")))?;
  let index_raw =
    index_raw.ok_or_else(|| LsmErr::Obj(Box::from("missing coalesced SST index block")))?;
  Ok((filter_raw, index_raw))
}

pub(crate) fn sst_overlaps(
  domain: FilterKeyDomain,
  meta: &SstMeta,
  start: &[u8],
  end: &[u8],
) -> bool {
  compare_domain_keys(domain, meta.max_key.as_slice(), start) != Ordering::Less
    && (end.is_empty()
      || compare_domain_keys(domain, meta.min_key.as_slice(), end) == Ordering::Less)
}
