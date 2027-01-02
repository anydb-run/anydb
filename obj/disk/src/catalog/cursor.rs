//! Bidirectional ordered cursor merging LSM `prefix_block` segments and WAL overlay.

use std::{
  cmp::Ordering,
  collections::{BTreeMap, VecDeque},
  ops::Bound::{Excluded, Included, Unbounded},
  rc::Rc,
};

use anydb_spi_obj::{ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjResult};
use hio_exec::yield_now;

const CURSOR_TOMBSTONE_YIELD_EVERY: usize = 512;

use crate::catalog::{
  CatalogEntry, CatalogIndex, CatalogScanStats, DeltaOp, LsmSegment, format::CatalogSlot,
  prefix_upper_bound,
};

struct SegScan {
  idx: Rc<CatalogIndex>,
  leaf_id: u32,
  items: VecDeque<(Vec<u8>, CatalogSlot)>,
}

impl SegScan {
  #[inline]
  fn front_key(&self) -> Option<&[u8]> {
    self.items.front().map(|(k, _)| k.as_slice())
  }

  #[inline]
  fn back_key(&self) -> Option<&[u8]> {
    self.items.back().map(|(k, _)| k.as_slice())
  }
}

/// Bidirectional ordered cursor over immutable [`CatalogIndex`] LSM segments plus WAL overlay.
pub struct CatalogCursor {
  segments: Rc<Vec<LsmSegment>>,
  overlay: Rc<BTreeMap<String, DeltaOp>>,
  prefix: Vec<u8>,
  upper_bound: Option<Vec<u8>>,
  // Forward iteration state.
  fwd_segs: Vec<SegScan>,
  fwd_mem_cursor: Option<Vec<u8>>,
  fwd_mem_start: Option<Vec<u8>>,
  // Reverse iteration state.
  rev_segs: Vec<SegScan>,
  rev_mem_cursor: Option<Vec<u8>>,
  rev_mem_end: Option<Vec<u8>>,
  stats: CatalogScanStats,
}

impl CatalogCursor {
  /// Constructs a cursor over ordered LSM segments (newest first) and an in-memory overlay map.
  pub(crate) fn new(segments: Rc<Vec<LsmSegment>>, overlay: Rc<BTreeMap<String, DeltaOp>>) -> Self {
    Self {
      segments,
      overlay,
      prefix: Vec::new(),
      upper_bound: None,
      fwd_segs: Vec::new(),
      fwd_mem_cursor: None,
      fwd_mem_start: None,
      rev_segs: Vec::new(),
      rev_mem_cursor: None,
      rev_mem_end: None,
      stats: CatalogScanStats::default(),
    }
  }

  /// Returns traversal statistics accumulated by this cursor.
  pub const fn stats(&self) -> CatalogScanStats {
    self.stats
  }

  #[inline]
  fn within_upper(&self, key: &[u8]) -> bool {
    self.upper_bound.as_deref().is_none_or(|ub| key < ub)
  }

  /// Positions the forward cursor at the first key matching `prefix`.
  pub async fn seek_prefix(&mut self, prefix: &str) -> ObjResult<()> {
    self.seek_after(prefix, None).await
  }

  /// Positions the forward cursor at the first key matching `prefix` and strictly after `start_after`.
  pub async fn seek_after(&mut self, prefix: &str, start_after: Option<&str>) -> ObjResult<()> {
    self.prefix = prefix.as_bytes().to_vec();
    self.upper_bound = prefix_upper_bound(&self.prefix);
    let seek_key = match start_after {
      Some(after) if after.as_bytes() >= self.prefix.as_slice() => {
        let mut k = after.as_bytes().to_vec();
        k.push(0);
        k
      }
      _ => self.prefix.clone(),
    };
    self.seek_from(seek_key).await
  }

  /// Positions the forward cursor across an inclusive byte key range `[start_key, end_key_incl]`.
  pub(crate) async fn seek_range(
    &mut self,
    start_key: &[u8],
    end_key_incl: &[u8],
  ) -> ObjResult<()> {
    self.prefix = start_key.to_vec();
    let mut ub = Vec::with_capacity(end_key_incl.len() + 1);
    ub.extend_from_slice(end_key_incl);
    ub.push(0);
    self.upper_bound = Some(ub);
    self.seek_from(start_key.to_vec()).await
  }

  async fn seek_from(&mut self, seek_key: Vec<u8>) -> ObjResult<()> {
    self.stats = CatalogScanStats::default();
    self.fwd_segs.clear();
    self.fwd_mem_cursor = None;

    if let Some(ref ub) = self.upper_bound
      && seek_key.as_slice() >= ub.as_slice()
    {
      self.fwd_mem_start = None;
      return Ok(());
    }
    self.fwd_mem_start = Some(seek_key.clone());

    let segments = Rc::clone(&self.segments);
    for seg in segments.iter() {
      if !seg.overlaps_range(&seek_key, self.upper_bound.as_deref()) {
        continue;
      }
      let idx = Rc::clone(&seg.idx);
      let Some(start_leaf_id) = idx.seek_leaf_id(&seek_key, &mut self.stats).await? else {
        continue;
      };
      let mut leaf_id = start_leaf_id;
      let leaf_cnt = idx.leaf_cnt();
      while leaf_id < leaf_cnt {
        let leaf = idx.load_leaf(leaf_id, &mut self.stats).await?;
        let block = leaf.block_ref()?;
        let mut c = block.iter();
        let mut row_idx = 0_usize;
        let mut items = VecDeque::new();
        let mut ended_past_upper = false;
        while c.valid() {
          if let Some(k) = c.key() {
            if !self.within_upper(k) {
              ended_past_upper = true;
              break;
            }
            if k >= seek_key.as_slice() {
              let slot = leaf.slot_at(row_idx, k.len())?;
              items.push_back((k.to_vec(), slot));
            }
          }
          row_idx += 1;
          if !c.advance() {
            break;
          }
        }
        if !items.is_empty() {
          self.fwd_segs.push(SegScan {
            idx,
            leaf_id,
            items,
          });
          break;
        }
        // If this leaf ended before `seek_key` (not upper_bound truncation), check next leaf.
        if ended_past_upper {
          break;
        }
        leaf_id = leaf_id.saturating_add(1);
      }
    }
    Ok(())
  }

  /// Positions the reverse cursor at the last key matching `prefix`.
  pub async fn seek_prefix_last(&mut self, prefix: &str) -> ObjResult<()> {
    self.prefix = prefix.as_bytes().to_vec();
    self.upper_bound = prefix_upper_bound(&self.prefix);
    self.stats = CatalogScanStats::default();
    self.rev_segs.clear();
    self.rev_mem_cursor = None;
    self.rev_mem_end = self.upper_bound.clone();

    let segments = Rc::clone(&self.segments);
    for seg in segments.iter() {
      if !seg.overlaps_range(&self.prefix, self.upper_bound.as_deref()) {
        continue;
      }
      let idx = Rc::clone(&seg.idx);
      if idx.leaf_cnt() == 0 {
        continue;
      }
      let mut leaf_id = match self.upper_bound.as_deref() {
        Some(ub) => idx.seek_leaf_id(ub, &mut self.stats).await?.unwrap_or(0),
        None => idx.leaf_cnt() - 1,
      };
      loop {
        let leaf = idx.load_leaf(leaf_id, &mut self.stats).await?;
        let block = leaf.block_ref()?;
        let mut c = block.iter();
        let mut row_idx = 0_usize;
        let mut items = VecDeque::new();
        while c.valid() {
          if let Some(k) = c.key() {
            if !self.within_upper(k) {
              break;
            }
            if k >= self.prefix.as_slice() {
              let slot = leaf.slot_at(row_idx, k.len())?;
              items.push_back((k.to_vec(), slot));
            }
          }
          row_idx += 1;
          if !c.advance() {
            break;
          }
        }
        if !items.is_empty() {
          self.rev_segs.push(SegScan {
            idx,
            leaf_id,
            items,
          });
          break;
        }
        let mut first_c = block.iter();
        first_c.seek_to_first();
        if first_c.key().is_some_and(|k| k < self.prefix.as_slice()) || leaf_id == 0 {
          break;
        }
        leaf_id -= 1;
      }
    }
    Ok(())
  }

  fn next_mem_entry(&self) -> Option<(&str, &DeltaOp)> {
    let pair = match self.fwd_mem_cursor.as_deref() {
      Some(prev) => match str::from_utf8(prev) {
        Ok(s) => self
          .overlay
          .range::<str, _>((Excluded(s), Unbounded))
          .next(),
        Err(_) => self.overlay.iter().find(|(k, _)| k.as_bytes() > prev),
      },
      None => {
        let start = self.fwd_mem_start.as_deref()?;
        match str::from_utf8(start) {
          Ok(s) => self
            .overlay
            .range::<str, _>((Included(s), Unbounded))
            .next(),
          Err(_) => self.overlay.iter().find(|(k, _)| k.as_bytes() >= start),
        }
      }
    }?;
    if !self.within_upper(pair.0.as_bytes()) {
      return None;
    }
    Some((pair.0.as_str(), pair.1))
  }

  fn prev_mem_entry(&self) -> Option<(&str, &DeltaOp)> {
    let end_key = match &self.rev_mem_cursor {
      Some(prev) => prev.as_slice(),
      None => match self.rev_mem_end.as_deref() {
        Some(ub) => ub,
        None => {
          let pair = self.overlay.iter().next_back()?;
          return (pair.0.as_bytes() >= self.prefix.as_slice())
            .then_some((pair.0.as_str(), pair.1));
        }
      },
    };
    let pair = match str::from_utf8(end_key) {
      Ok(s) => self
        .overlay
        .range::<str, _>((Unbounded, Excluded(s)))
        .next_back(),
      Err(_) => self
        .overlay
        .iter()
        .rev()
        .find(|(k, _)| k.as_bytes() < end_key),
    }?;
    if pair.0.as_bytes() < self.prefix.as_slice() {
      return None;
    }
    Some((pair.0.as_str(), pair.1))
  }

  async fn pop_fwd_seg(&mut self, seg_idx: usize) -> ObjResult<()> {
    let seg = &mut self.fwd_segs[seg_idx];
    let _ = seg.items.pop_front();
    if seg.items.is_empty() {
      let next_leaf_id = seg.leaf_id.saturating_add(1);
      if next_leaf_id < seg.idx.leaf_cnt() {
        let leaf = seg.idx.load_leaf(next_leaf_id, &mut self.stats).await?;
        let block = leaf.block_ref()?;
        let mut c = block.iter();
        let mut row_idx = 0_usize;
        while c.valid() {
          if let Some(k) = c.key() {
            if let Some(ref ub) = self.upper_bound
              && k >= ub.as_slice()
            {
              break;
            }
            let slot = leaf.slot_at(row_idx, k.len())?;
            seg.items.push_back((k.to_vec(), slot));
          }
          row_idx += 1;
          if !c.advance() {
            break;
          }
        }
        seg.leaf_id = next_leaf_id;
      }
    }
    Ok(())
  }

  async fn pop_rev_seg(&mut self, seg_idx: usize) -> ObjResult<()> {
    let seg = &mut self.rev_segs[seg_idx];
    let _ = seg.items.pop_back();
    if seg.items.is_empty() && seg.leaf_id > 0 {
      let prev_leaf_id = seg.leaf_id - 1;
      let leaf = seg.idx.load_leaf(prev_leaf_id, &mut self.stats).await?;
      let block = leaf.block_ref()?;
      let mut c = block.iter();
      let mut row_idx = 0_usize;
      while c.valid() {
        if let Some(k) = c.key()
          && k >= self.prefix.as_slice()
        {
          let slot = leaf.slot_at(row_idx, k.len())?;
          seg.items.push_back((k.to_vec(), slot));
        }
        row_idx += 1;
        if !c.advance() {
          break;
        }
      }
      seg.leaf_id = prev_leaf_id;
    }
    Ok(())
  }

  /// Yields the next live `(ObjKey, CatalogEntry)` in ascending order.
  pub async fn next_entry(&mut self) -> ObjResult<Option<(ObjKey, CatalogEntry)>> {
    let mut skipped_tombstones = 0_usize;
    loop {
      let mem_next = self.next_mem_entry();
      let mut min_key: Option<&[u8]> = mem_next.map(|(k, _)| k.as_bytes());
      for seg in &self.fwd_segs {
        if let Some(sk) = seg.front_key() {
          match min_key {
            None => min_key = Some(sk),
            Some(cur) if sk < cur => min_key = Some(sk),
            _ => {}
          }
        }
      }
      let Some(min_key) = min_key else {
        return Ok(None);
      };
      let mem_op = mem_next
        .filter(|(k, _)| k.as_bytes() == min_key)
        .map(|(_, op)| *op);
      let target = min_key.to_vec();

      let mut winner: Option<CatalogSlot> = None;
      if let Some(mop) = mem_op {
        self.fwd_mem_cursor = Some(target.clone());
        winner = Some(match mop {
          DeltaOp::Put(entry) => CatalogSlot::Put(entry),
          DeltaOp::Tombstone { lsn, epoch } => CatalogSlot::Tombstone { lsn, epoch },
        });
      }

      for seg_i in 0..self.fwd_segs.len() {
        let matches = self.fwd_segs[seg_i]
          .front_key()
          .is_some_and(|k| k == target.as_slice());
        if matches {
          if winner.is_none()
            && let Some((_, slot)) = self.fwd_segs[seg_i].items.front()
          {
            winner = Some(*slot);
          }
          self.pop_fwd_seg(seg_i).await?;
        }
      }

      self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
      if let Some(CatalogSlot::Put(entry)) = winner {
        let key_str = str::from_utf8(&target).map_err(|_| ObjErr::InvalidKey)?;
        return Ok(Some((ObjKey::parse(key_str)?, entry)));
      }
      skipped_tombstones = skipped_tombstones.saturating_add(1);
      if skipped_tombstones >= CURSOR_TOMBSTONE_YIELD_EVERY {
        skipped_tombstones = 0;
        yield_now().await;
      }
    }
  }

  /// Yields the next live `(ObjKey, CatalogEntry)` in descending order.
  pub async fn prev_entry(&mut self) -> ObjResult<Option<(ObjKey, CatalogEntry)>> {
    let mut skipped_tombstones = 0_usize;
    loop {
      let mem_prev = self.prev_mem_entry();
      let mut max_key: Option<&[u8]> = mem_prev.map(|(k, _)| k.as_bytes());
      for seg in &self.rev_segs {
        if let Some(sk) = seg.back_key() {
          match max_key {
            None => max_key = Some(sk),
            Some(cur) if sk.cmp(cur) == Ordering::Greater => max_key = Some(sk),
            _ => {}
          }
        }
      }
      let Some(max_key) = max_key else {
        return Ok(None);
      };
      let mem_op = mem_prev
        .filter(|(k, _)| k.as_bytes() == max_key)
        .map(|(_, op)| *op);
      let target = max_key.to_vec();

      let mut winner: Option<CatalogSlot> = None;
      if let Some(mop) = mem_op {
        self.rev_mem_cursor = Some(target.clone());
        winner = Some(match mop {
          DeltaOp::Put(entry) => CatalogSlot::Put(entry),
          DeltaOp::Tombstone { lsn, epoch } => CatalogSlot::Tombstone { lsn, epoch },
        });
      }

      for seg_i in 0..self.rev_segs.len() {
        let matches = self.rev_segs[seg_i]
          .back_key()
          .is_some_and(|k| k == target.as_slice());
        if matches {
          if winner.is_none()
            && let Some((_, slot)) = self.rev_segs[seg_i].items.back()
          {
            winner = Some(*slot);
          }
          self.pop_rev_seg(seg_i).await?;
        }
      }

      self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
      if let Some(CatalogSlot::Put(entry)) = winner {
        let key_str = str::from_utf8(&target).map_err(|_| ObjErr::InvalidKey)?;
        return Ok(Some((ObjKey::parse(key_str)?, entry)));
      }
      skipped_tombstones = skipped_tombstones.saturating_add(1);
      if skipped_tombstones >= CURSOR_TOMBSTONE_YIELD_EVERY {
        skipped_tombstones = 0;
        yield_now().await;
      }
    }
  }
}

/// Executes one bounded paginated query using a [`CatalogCursor`].
pub(crate) async fn list_page_with_cursor(
  mut cursor: CatalogCursor,
  req: &ListPageReq,
) -> ObjResult<(ListPage, CatalogScanStats)> {
  if req.limit == 0 {
    return Ok((
      ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      },
      CatalogScanStats::default(),
    ));
  }
  cursor
    .seek_after(
      &req.prefix,
      req.start_after.as_ref().map(ListCursor::as_str),
    )
    .await?;
  let mut item_li = Vec::with_capacity(req.limit.min(256).saturating_add(1));
  let want = req.limit.saturating_add(1);
  while item_li.len() < want {
    let Some((key, entry)) = cursor.next_entry().await? else {
      break;
    };
    item_li.push(entry.into_meta(key));
  }
  let truncated = item_li.len() > req.limit;
  if truncated {
    item_li.pop();
  }
  let next_cursor = truncated
    .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
    .flatten();
  Ok((
    ListPage {
      item_li,
      next_cursor,
      truncated,
    },
    cursor.stats(),
  ))
}
