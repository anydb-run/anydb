use super::{util::*, *};
use super::plan::*;

impl InProbeIndex {
  pub(super) fn new(val_width: usize) -> Self {
    Self {
      val_width,
      groups: Vec::new(),
      group_buckets: HashMap::default(),
      full_entries: Vec::new(),
      full_buckets: HashMap::default(),
      partial_entries: Vec::new(),
      partial_buckets: HashMap::default(),
      lazy_full_proj: HashMap::default(),
      used_byte: 0,
    }
  }

  pub(super) fn find_group(&self, corr_key: &[OwnedDatum]) -> Option<u32> {
    let h = hash_tuple(corr_key);
    self
      .group_buckets
      .get(&h)?
      .iter()
      .copied()
      .find(|&id| tuple_eq(&self.groups[id as usize].corr_key, corr_key))
  }

  pub(super) fn find_or_insert_group(&mut self, corr_key: &[OwnedDatum]) -> Result<u32> {
    let h = hash_tuple(corr_key);
    if let Some(bucket) = self.group_buckets.get(&h)
      && let Some(&id) = bucket
        .iter()
        .find(|&&id| tuple_eq(&self.groups[id as usize].corr_key, corr_key))
    {
      return Ok(id);
    }
    let id = u32::try_from(self.groups.len()).map_err(|_| Error::WorkMemExceeded)?;
    let corr_owned: SmallVec<[OwnedDatum; 2]> = corr_key.iter().cloned().collect();
    let charge = size_of::<InGroup>()
      .saturating_add(if corr_key.is_empty() {
        0
      } else {
        row_work_mem_byte(corr_key)
      })
      .saturating_add(16);
    self.used_byte = self.used_byte.saturating_add(charge);
    self.groups.push(InGroup {
      corr_key: corr_owned,
      has_any_row: false,
      has_all_null_val: false,
      full_entry_li: Vec::new(),
      partial_masks: SmallVec::new(),
      partial_entry_li: Vec::new(),
    });
    self.group_buckets.entry(h).or_default().push(id);
    Ok(id)
  }

  pub(super) fn insert(&mut self, corr_key: &[OwnedDatum], val_tuple: &[OwnedDatum]) -> Result<()> {
    let group_id = self.find_or_insert_group(corr_key)?;
    self.groups[group_id as usize].has_any_row = true;
    let mask = tuple_non_null_mask(val_tuple);
    if mask == 0 {
      self.groups[group_id as usize].has_all_null_val = true;
      return Ok(());
    }
    let full = full_mask(self.val_width);
    if mask == full {
      let h = hash_group_tuple(group_id, val_tuple);
      if let Some(bucket) = self.full_buckets.get(&h)
        && bucket.iter().any(|&idx| {
          let entry = &self.full_entries[idx as usize];
          entry.group_id == group_id && tuple_eq(&entry.val_li, val_tuple)
        })
      {
        return Ok(());
      }
      let idx = u32::try_from(self.full_entries.len()).map_err(|_| Error::WorkMemExceeded)?;
      let charge = size_of::<InFullEntry>()
        .saturating_add(row_work_mem_byte(val_tuple))
        .saturating_add(20);
      self.used_byte = self.used_byte.saturating_add(charge);
      self.full_entries.push(InFullEntry {
        group_id,
        val_li: val_tuple.iter().cloned().collect(),
      });
      self.full_buckets.entry(h).or_default().push(idx);
      self.groups[group_id as usize].full_entry_li.push(idx);
      return Ok(());
    }

    let h = hash_group_masked_tuple(group_id, mask, val_tuple);
    if let Some(bucket) = self.partial_buckets.get(&h)
      && bucket.iter().any(|&idx| {
        let entry = &self.partial_entries[idx as usize];
        entry.group_id == group_id
          && entry.mask == mask
          && masked_tuple_eq(&entry.val_li, val_tuple, mask)
      })
    {
      return Ok(());
    }
    let idx = u32::try_from(self.partial_entries.len()).map_err(|_| Error::WorkMemExceeded)?;
    let charge = size_of::<InPartialEntry>()
      .saturating_add(row_work_mem_byte(val_tuple))
      .saturating_add(20);
    self.used_byte = self.used_byte.saturating_add(charge);
    self.partial_entries.push(InPartialEntry {
      group_id,
      mask,
      val_li: val_tuple.iter().cloned().collect(),
    });
    self.partial_buckets.entry(h).or_default().push(idx);
    let group = &mut self.groups[group_id as usize];
    group.partial_entry_li.push(idx);
    if !group.partial_masks.contains(&mask) {
      group.partial_masks.push(mask);
    }
    Ok(())
  }

  pub(super) fn probe<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    corr_key: &[OwnedDatum],
    left_val_li: &[OwnedDatum],
    budget: usize,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
    let Some(group_id) = self.find_group(corr_key) else {
      return Ok(OwnedDatum::Bool(false));
    };
    let group_idx = group_id as usize;
    if !self.groups[group_idx].has_any_row {
      return Ok(OwnedDatum::Bool(false));
    }
    let l_mask = tuple_non_null_mask(left_val_li);
    if l_mask == 0 {
      return Ok(OwnedDatum::Null);
    }
    let full = full_mask(self.val_width);
    if l_mask == full {
      let h = hash_group_tuple(group_id, left_val_li);
      if let Some(bucket) = self.full_buckets.get(&h) {
        for (step, &idx) in bucket.iter().enumerate() {
          ctx.tick(step)?;
          let entry = &self.full_entries[idx as usize];
          if entry.group_id == group_id && tuple_eq(&entry.val_li, left_val_li) {
            return Ok(OwnedDatum::Bool(true));
          }
        }
      }
      let group = &self.groups[group_idx];
      if group.has_all_null_val {
        return Ok(OwnedDatum::Null);
      }
      for &r_mask in &group.partial_masks {
        let h = hash_group_masked_tuple(group_id, r_mask, left_val_li);
        if let Some(bucket) = self.partial_buckets.get(&h) {
          for (step, &idx) in bucket.iter().enumerate() {
            ctx.tick(step)?;
            let entry = &self.partial_entries[idx as usize];
            if entry.group_id == group_id
              && entry.mask == r_mask
              && masked_tuple_eq(&entry.val_li, left_val_li, r_mask)
            {
              return Ok(OwnedDatum::Null);
            }
          }
        }
      }
      return Ok(OwnedDatum::Bool(false));
    }

    if self.groups[group_idx].has_all_null_val {
      return Ok(OwnedDatum::Null);
    }
    if !self.groups[group_idx].full_entry_li.is_empty() {
      if !self.lazy_full_proj.contains_key(&l_mask) {
        let est = self.full_entries.len().saturating_mul(
          size_of::<u64>()
            .saturating_add(size_of::<SmallVec<[u32; 1]>>())
            .saturating_add(16),
        );
        if est <= budget {
          if self.used_byte.saturating_add(est) > budget {
            self.lazy_full_proj.clear();
          }
          if self.used_byte.saturating_add(est) <= budget {
            let mut proj: BucketMap = HashMap::default();
            for (idx, entry) in self.full_entries.iter().enumerate() {
              ctx.tick(idx)?;
              let h = hash_group_masked_tuple(entry.group_id, l_mask, &entry.val_li);
              if let Ok(entry_idx) = u32::try_from(idx) {
                proj.entry(h).or_default().push(entry_idx);
              }
            }
            self.lazy_full_proj.insert(l_mask, proj);
          }
        }
      }
      if let Some(proj) = self.lazy_full_proj.get(&l_mask) {
        let h = hash_group_masked_tuple(group_id, l_mask, left_val_li);
        if let Some(bucket) = proj.get(&h) {
          for (step, &idx) in bucket.iter().enumerate() {
            ctx.tick(step)?;
            let entry = &self.full_entries[idx as usize];
            if entry.group_id == group_id && masked_tuple_eq(&entry.val_li, left_val_li, l_mask) {
              return Ok(OwnedDatum::Null);
            }
          }
        }
      } else {
        for (step, &idx) in self.groups[group_idx].full_entry_li.iter().enumerate() {
          ctx.tick(step)?;
          let entry = &self.full_entries[idx as usize];
          if masked_tuple_eq(&entry.val_li, left_val_li, l_mask) {
            return Ok(OwnedDatum::Null);
          }
        }
      }
    }
    for (step, &idx) in self.groups[group_idx].partial_entry_li.iter().enumerate() {
      ctx.tick(step)?;
      let entry = &self.partial_entries[idx as usize];
      let common = l_mask & entry.mask;
      if common == 0 || masked_tuple_eq(&entry.val_li, left_val_li, common) {
        return Ok(OwnedDatum::Null);
      }
    }
    Ok(OwnedDatum::Bool(false))
  }
}

async fn flush_in_spill_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  schema: &[SqlType],
  part: u16,
  buf: &mut Vec<DataRow>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if buf.is_empty() {
    return Ok(());
  }
  let row_li = take(buf);
  let chunk = DataChunk::from_owned_row_li(schema.to_vec(), row_li)?;
  manager
    .write_run(part, &chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}

pub(super) struct InSpillWriter<'a> {
  pub(super) manager: &'a mut SpillManager<SpillBackend>,
  pub(super) schema: &'a [SqlType],
  pub(super) part_buf_li: Vec<Vec<DataRow>>,
  pub(super) is_uncorr: bool,
  pub(super) uncorr_flags: (bool, bool, bool),
}

impl InSpillWriter<'_> {
  pub(super) async fn stage_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    corr_key: &[OwnedDatum],
    val_tuple: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let part = if self.is_uncorr {
      self.uncorr_flags.0 = true;
      let mask = tuple_non_null_mask(val_tuple);
      if mask == 0 {
        self.uncorr_flags.1 = true;
        return Ok(());
      }
      if mask == full_mask(val_tuple.len()) {
        in_partition(hash_tuple(val_tuple))
      } else {
        self.uncorr_flags.2 = true;
        IN_PARTIAL_NULL_PART
      }
    } else {
      in_partition(hash_tuple(corr_key))
    };
    let mut row = Vec::with_capacity(corr_key.len().saturating_add(val_tuple.len()));
    row.extend(corr_key.iter().cloned());
    row.extend(val_tuple.iter().cloned());
    let full = {
      let Some(buf) = self.part_buf_li.get_mut(usize::from(part)) else {
        return Ok(());
      };
      buf.push(row);
      buf.len() >= IN_SPILL_BATCH_ROW_CNT
    };
    if full && let Some(buf) = self.part_buf_li.get_mut(usize::from(part)) {
      flush_in_spill_part(self.manager, self.schema, part, buf, ctx).await?;
    }
    Ok(())
  }

  pub(super) async fn flush_all<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..=IN_PARTIAL_NULL_PART {
      if let Some(buf) = self.part_buf_li.get_mut(usize::from(part)) {
        flush_in_spill_part(self.manager, self.schema, part, buf, ctx).await?;
      }
    }
    Ok(())
  }
}
