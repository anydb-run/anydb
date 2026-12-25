//! Bidirectional ordered cursor merging checkpointed `prefix_block` leaves and WAL overlay.

use std::{
  cmp::Ordering,
  collections::BTreeMap,
  ops::Bound::{Excluded, Included, Unbounded},
  rc::Rc,
};

use anydb_spi_obj::{ListCursor, ListPage, ListPageReq, ObjErr, ObjKey, ObjResult};

use crate::catalog::{
  CatalogEntry, CatalogIndex, CatalogScanStats, DeltaOp, index::LoadedLeaf, prefix_upper_bound,
};

struct LeafPos {
  leaf: LoadedLeaf,
  key: Vec<u8>,
  val: Vec<u8>,
}

/// Bidirectional ordered cursor over a checkpointed [`CatalogIndex`] plus in-memory overlay.
pub struct CatalogCursor {
  index: Option<Rc<CatalogIndex>>,
  overlay: BTreeMap<String, DeltaOp>,
  prefix: Vec<u8>,
  upper_bound: Option<Vec<u8>>,
  // Forward iteration state.
  fwd_disk: Option<LeafPos>,
  fwd_mem_cursor: Option<Vec<u8>>,
  fwd_mem_start: Option<Vec<u8>>,
  // Reverse iteration state.
  rev_disk: Option<LeafPos>,
  rev_mem_cursor: Option<Vec<u8>>,
  rev_mem_end: Option<Vec<u8>>,
  stats: CatalogScanStats,
}

impl CatalogCursor {
  /// Constructs a new cursor over an optional checkpoint index and overlay map.
  pub(crate) fn new(index: Option<Rc<CatalogIndex>>, overlay: BTreeMap<String, DeltaOp>) -> Self {
    Self {
      index,
      overlay,
      prefix: Vec::new(),
      upper_bound: None,
      fwd_disk: None,
      fwd_mem_cursor: None,
      fwd_mem_start: None,
      rev_disk: None,
      rev_mem_cursor: None,
      rev_mem_end: None,
      stats: CatalogScanStats::default(),
    }
  }

  /// Returns traversal statistics accumulated by this cursor.
  pub const fn stats(&self) -> CatalogScanStats {
    self.stats
  }

  /// Positions the forward cursor at the first key matching `prefix`.
  pub async fn seek_prefix(&mut self, prefix: &str) -> ObjResult<()> {
    self.seek_after(prefix, None).await
  }

  /// Positions the forward cursor at the first key matching `prefix` and strictly after `start_after`.
  pub async fn seek_after(&mut self, prefix: &str, start_after: Option<&str>) -> ObjResult<()> {
    self.prefix = prefix.as_bytes().to_vec();
    self.upper_bound = prefix_upper_bound(&self.prefix);
    self.stats = CatalogScanStats::default();
    self.fwd_disk = None;
    self.fwd_mem_cursor = None;

    let seek_key = match start_after {
      Some(after) if after.as_bytes() >= self.prefix.as_slice() => {
        let mut k = after.as_bytes().to_vec();
        k.push(0);
        k
      }
      _ => self.prefix.clone(),
    };
    if let Some(ref ub) = self.upper_bound
      && seek_key.as_slice() >= ub.as_slice()
    {
      self.fwd_mem_start = None;
      return Ok(());
    }
    self.fwd_mem_start = Some(seek_key.clone());

    if let Some(idx) = self.index.clone()
      && let Some(start_leaf_id) = idx.seek_leaf_id(&seek_key, &mut self.stats).await?
    {
      let mut leaf_id = start_leaf_id;
      let leaf_cnt = idx.leaf_cnt();
      while leaf_id < leaf_cnt {
        let leaf = idx.load_leaf(leaf_id, &mut self.stats).await?;
        let cursor = leaf.keys.seek(&seek_key);
        if let (Some(k), Some(v)) = (cursor.key(), cursor.val()) {
          let k_owned = k.to_vec();
          let v_owned = v.to_vec();
          if self.within_upper(&k_owned) {
            self.fwd_disk = Some(LeafPos {
              leaf,
              key: k_owned,
              val: v_owned,
            });
          }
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
    self.rev_disk = None;
    self.rev_mem_cursor = None;
    self.rev_mem_end = self.upper_bound.clone();

    if let Some(idx) = self.index.clone()
      && idx.leaf_cnt() > 0
    {
      let mut leaf_id = match self.upper_bound.as_deref() {
        Some(ub) => idx.seek_leaf_id(ub, &mut self.stats).await?.unwrap_or(0),
        None => idx.leaf_cnt() - 1,
      };
      loop {
        let leaf = idx.load_leaf(leaf_id, &mut self.stats).await?;
        let cursor = match self.upper_bound.as_deref() {
          Some(ub) => {
            let mut c = leaf.keys.seek(ub);
            if c.valid() {
              if !c.prev() {
                c = leaf.keys.iter();
                c.seek_to_last();
                if c.key().is_some_and(|k| k >= ub) {
                  if leaf_id == 0 {
                    break;
                  }
                  leaf_id -= 1;
                  continue;
                }
              }
            } else {
              c.seek_to_last();
            }
            c
          }
          None => {
            let mut c = leaf.keys.iter();
            c.seek_to_last();
            c
          }
        };
        if let (Some(k), Some(v)) = (cursor.key(), cursor.val()) {
          let k_owned = k.to_vec();
          let v_owned = v.to_vec();
          if k_owned.as_slice() >= self.prefix.as_slice() && self.within_upper(&k_owned) {
            self.rev_disk = Some(LeafPos {
              leaf,
              key: k_owned,
              val: v_owned,
            });
            break;
          }
          if k_owned.as_slice() < self.prefix.as_slice() {
            break;
          }
        }
        if leaf_id == 0 {
          break;
        }
        leaf_id -= 1;
      }
    }
    Ok(())
  }

  #[inline]
  fn within_upper(&self, key: &[u8]) -> bool {
    self.upper_bound.as_deref().is_none_or(|ub| key < ub)
  }

  fn next_mem_entry(&self) -> Option<(&str, &DeltaOp)> {
    let start_key = match &self.fwd_mem_cursor {
      Some(prev) => {
        let mut next = prev.clone();
        next.push(0);
        next
      }
      None => self.fwd_mem_start.clone()?,
    };
    let start_str = str::from_utf8(&start_key).ok();
    let pair = match start_str {
      Some(s) => self
        .overlay
        .range::<str, _>((Included(s), Unbounded))
        .next(),
      None => self
        .overlay
        .iter()
        .find(|(k, _)| k.as_bytes() >= start_key.as_slice()),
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

  async fn advance_fwd_disk(&mut self) -> ObjResult<()> {
    let Some(cur) = self.fwd_disk.take() else {
      return Ok(());
    };
    let mut c = cur.leaf.keys.seek(&cur.key);
    if c.advance()
      && let (Some(k), Some(v)) = (c.key(), c.val())
    {
      let k_owned = k.to_vec();
      let v_owned = v.to_vec();
      if self.within_upper(&k_owned) {
        self.fwd_disk = Some(LeafPos {
          leaf: cur.leaf,
          key: k_owned,
          val: v_owned,
        });
      }
      return Ok(());
    }
    let next_leaf_id = cur.leaf.leaf_id.saturating_add(1);
    if let Some(idx) = self.index.clone()
      && next_leaf_id < idx.leaf_cnt()
    {
      let next_leaf = idx.load_leaf(next_leaf_id, &mut self.stats).await?;
      let c = next_leaf.keys.iter();
      if let (Some(k), Some(v)) = (c.key(), c.val()) {
        let k_owned = k.to_vec();
        let v_owned = v.to_vec();
        if self.within_upper(&k_owned) {
          self.fwd_disk = Some(LeafPos {
            leaf: next_leaf,
            key: k_owned,
            val: v_owned,
          });
        }
      }
    }
    Ok(())
  }

  async fn advance_rev_disk(&mut self) -> ObjResult<()> {
    let Some(cur) = self.rev_disk.take() else {
      return Ok(());
    };
    let mut c = cur.leaf.keys.seek(&cur.key);
    if c.prev()
      && let (Some(k), Some(v)) = (c.key(), c.val())
    {
      let k_owned = k.to_vec();
      let v_owned = v.to_vec();
      if k_owned.as_slice() >= self.prefix.as_slice() {
        self.rev_disk = Some(LeafPos {
          leaf: cur.leaf,
          key: k_owned,
          val: v_owned,
        });
      }
      return Ok(());
    }
    if cur.leaf.leaf_id > 0
      && let Some(idx) = self.index.clone()
    {
      let prev_leaf = idx.load_leaf(cur.leaf.leaf_id - 1, &mut self.stats).await?;
      let mut c = prev_leaf.keys.iter();
      c.seek_to_last();
      if let (Some(k), Some(v)) = (c.key(), c.val()) {
        let k_owned = k.to_vec();
        let v_owned = v.to_vec();
        if k_owned.as_slice() >= self.prefix.as_slice() {
          self.rev_disk = Some(LeafPos {
            leaf: prev_leaf,
            key: k_owned,
            val: v_owned,
          });
        }
      }
    }
    Ok(())
  }

  /// Yields the next live `(ObjKey, CatalogEntry)` in ascending order.
  pub async fn next_entry(&mut self) -> ObjResult<Option<(ObjKey, CatalogEntry)>> {
    loop {
      let mem_next = self.next_mem_entry().map(|(k, op)| (k.to_owned(), *op));
      let disk_key = self.fwd_disk.as_ref().map(|p| p.key.as_slice());

      match (disk_key, mem_next) {
        (None, None) => return Ok(None),
        (Some(_), None) => {
          let Some(cur) = self.fwd_disk.as_ref() else {
            return Ok(None);
          };
          let key_str = str::from_utf8(&cur.key).map_err(|_| ObjErr::InvalidKey)?;
          let key = ObjKey::parse(key_str)?;
          let entry = cur.leaf.entry_from_val(&cur.val)?;
          self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
          self.advance_fwd_disk().await?;
          return Ok(Some((key, entry)));
        }
        (None, Some((mk, mop))) => {
          self.fwd_mem_cursor = Some(mk.as_bytes().to_vec());
          self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
          if let DeltaOp::Put(entry) = mop {
            return Ok(Some((ObjKey::parse(&mk)?, entry)));
          }
        }
        (Some(dk), Some((mk, mop))) => match dk.cmp(mk.as_bytes()) {
          Ordering::Less => {
            let Some(cur) = self.fwd_disk.as_ref() else {
              return Ok(None);
            };
            let key_str = str::from_utf8(&cur.key).map_err(|_| ObjErr::InvalidKey)?;
            let key = ObjKey::parse(key_str)?;
            let entry = cur.leaf.entry_from_val(&cur.val)?;
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            self.advance_fwd_disk().await?;
            return Ok(Some((key, entry)));
          }
          Ordering::Greater => {
            self.fwd_mem_cursor = Some(mk.as_bytes().to_vec());
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            if let DeltaOp::Put(entry) = mop {
              return Ok(Some((ObjKey::parse(&mk)?, entry)));
            }
          }
          Ordering::Equal => {
            self.fwd_mem_cursor = Some(mk.as_bytes().to_vec());
            self.advance_fwd_disk().await?;
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            if let DeltaOp::Put(entry) = mop {
              return Ok(Some((ObjKey::parse(&mk)?, entry)));
            }
          }
        },
      }
    }
  }

  /// Yields the next live `(ObjKey, CatalogEntry)` in descending order.
  pub async fn prev_entry(&mut self) -> ObjResult<Option<(ObjKey, CatalogEntry)>> {
    loop {
      let mem_prev = self.prev_mem_entry().map(|(k, op)| (k.to_owned(), *op));
      let disk_key = self.rev_disk.as_ref().map(|p| p.key.as_slice());

      match (disk_key, mem_prev) {
        (None, None) => return Ok(None),
        (Some(_), None) => {
          let Some(cur) = self.rev_disk.as_ref() else {
            return Ok(None);
          };
          let key_str = str::from_utf8(&cur.key).map_err(|_| ObjErr::InvalidKey)?;
          let key = ObjKey::parse(key_str)?;
          let entry = cur.leaf.entry_from_val(&cur.val)?;
          self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
          self.advance_rev_disk().await?;
          return Ok(Some((key, entry)));
        }
        (None, Some((mk, mop))) => {
          self.rev_mem_cursor = Some(mk.as_bytes().to_vec());
          self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
          if let DeltaOp::Put(entry) = mop {
            return Ok(Some((ObjKey::parse(&mk)?, entry)));
          }
        }
        (Some(dk), Some((mk, mop))) => match dk.cmp(mk.as_bytes()) {
          Ordering::Greater => {
            let Some(cur) = self.rev_disk.as_ref() else {
              return Ok(None);
            };
            let key_str = str::from_utf8(&cur.key).map_err(|_| ObjErr::InvalidKey)?;
            let key = ObjKey::parse(key_str)?;
            let entry = cur.leaf.entry_from_val(&cur.val)?;
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            self.advance_rev_disk().await?;
            return Ok(Some((key, entry)));
          }
          Ordering::Less => {
            self.rev_mem_cursor = Some(mk.as_bytes().to_vec());
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            if let DeltaOp::Put(entry) = mop {
              return Ok(Some((ObjKey::parse(&mk)?, entry)));
            }
          }
          Ordering::Equal => {
            self.rev_mem_cursor = Some(mk.as_bytes().to_vec());
            self.advance_rev_disk().await?;
            self.stats.candidates_visited = self.stats.candidates_visited.saturating_add(1);
            if let DeltaOp::Put(entry) = mop {
              return Ok(Some((ObjKey::parse(&mk)?, entry)));
            }
          }
        },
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
