// Recursive overflow spill of one Grace output partition.
//
// A single spilled partition can still exceed `work_mem` when the input is
// skewed. The overflow path rehashes it into salted sub-partitions and drains
// them depth first, so memory stays bounded by `work_mem` instead of the
// partition size.

/// Number of recursive sub-partitions of an overflowed spill partition.
const SUB_PART_CNT: u16 = 16;
/// Maximum recursive re-partition depth before accepting an oversized group.
const MAX_SUB_DEPTH: u8 = 8;
/// Rows buffered per sub-partition while re-partitioning.
const SUB_FLUSH_ROW_CNT: usize = 1_024;

/// One lazily loaded spilled output partition.
struct SpillOut {
  manager: SpillManager<SpillBackend>,
  /// Groups folded before the spill trigger, merged into their partition.
  seed_li: GroupValueLi,
  set: Vec<usize>,
  input_ty: Vec<SqlType>,
  part: u16,
  /// One past the highest partition this stage owns.
  part_end: u16,
  loaded: bool,
  group_li: GroupValueLi,
  cursor: usize,
  /// Recursive stage over one overflowed partition.
  child: Option<Box<SpillOut>>,
  /// Salt applied to the partition hash of this stage.
  salt: u64,
  /// Recursive depth of this stage.
  depth: u8,
}

impl<B: KvClient> AggregateExec<B> {
  async fn load_spill_partition<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut SpillOut,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let dense: Vec<usize> = (0..out.set.len()).collect();
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    let mut seed_part_li: GroupValueLi = Vec::new();
    let mut index = 0usize;
    let mut tick = 0usize;
    while index < out.seed_li.len() {
      ctx.tick(tick)?;
      tick = tick.saturating_add(1);
      let part = group_part_salted(&out.seed_li[index].0, &dense, out.salt, &mut key_buf)?;
      if part == out.part {
        seed_part_li.push(out.seed_li.swap_remove(index));
      } else {
        index = index.saturating_add(1);
      }
    }
    let mut table = GroupTable::with_capacity(seed_part_li.len());
    let mut datum_li: Vec<Datum<'_>> = Vec::with_capacity(dense.len());
    let mut raw_buf = SmallVec::<[u8; 64]>::new();
    for (seed_index, (value, state)) in seed_part_li.iter().enumerate() {
      ctx.tick(seed_index)?;
      // The group-table key, in contrast, must match what a folded spill row
      // computes, or an equal row would form a duplicate group.
      datum_li.clear();
      datum_li.extend(value.iter().map(OwnedDatum::as_datum));
      encode_group_key_into_small(&datum_li, &dense, &mut key_buf, &mut raw_buf)?;
      table.map.insert(key_buf.clone(), table.group_li.len());
      table.push_group(value.clone(), state.clone());
    }
    let mut reader_li = out
      .manager
      .part_reader_li(out.part, &out.input_ty, None, ctx)
      .await?;
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &self.agg_li,
      set: &out.set,
      key_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      raw_buf: SmallVec::new(),
    };
    let mut overflow = false;
    for reader in &mut reader_li {
      while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        fold_group_row(&mut fold_cfg, &mut table, &row, ctx)?;
        if table.byte() > work_mem && table.group_li.len() > 1 {
          if out.depth < MAX_SUB_DEPTH {
            overflow = true;
            break;
          }
          // Extreme collision at max depth: reject with 53200 instead of abandoning bounds.
          return Err(Error::WorkMemExceeded);
        }
        if table.group_li.len() <= 1 && table.byte() > ctx.work_mem.max(work_mem) {
          // A single group cannot be split by rehashing; reject once it crosses budget.
          return Err(Error::WorkMemExceeded);
        }
      }
      if overflow {
        break;
      }
    }
    drop(reader_li);
    if overflow {
      let child = self
        .build_sub_spill(out, seed_part_li, ctx)
        .await?;
      out.group_li.clear();
      out.cursor = 0;
      out.loaded = true;
      out.child = Some(Box::new(child));
      return Ok(());
    }
    // Release the partition seed copy as soon as the resident table is finalized.
    drop(seed_part_li);
    if out.seed_li.is_empty() {
      out.seed_li.shrink_to_fit();
    }
    out.group_li = table.group_li;
    out.cursor = 0;
    out.loaded = true;
    Ok(())
  }

  /// Rehashes one overflowed partition into salted sub-partitions.
  async fn build_sub_spill<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut SpillOut,
    seed_li: GroupValueLi,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<SpillOut> {
    let salt = out
      .salt
      .wrapping_mul(0x9e37_79b9_7f4a_7c15)
      .wrapping_add(u64::from(out.depth).saturating_add(1));
    let mut manager = out.manager.fresh().ok_or(Error::WorkMemExceeded)?;
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    let mut buf_li: Vec<Vec<DataRow>> = (0..usize::from(SUB_PART_CNT))
      .map(|_| Vec::new())
      .collect();
    let mut reader_li = out
      .manager
      .part_reader_li(out.part, &out.input_ty, None, ctx)
      .await?;
    for reader in &mut reader_li {
      while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        let part = usize::from(group_part_set_salted(&row, &out.set, salt, &mut key_buf)?);
        if let Some(buffer) = buf_li.get_mut(part) {
          buffer.push(row);
          if buffer.len() >= SUB_FLUSH_ROW_CNT {
            flush_sub_part(&mut manager, part, buffer, &out.input_ty, ctx).await?;
          }
        }
      }
    }
    drop(reader_li);
    for (part, buffer) in buf_li.iter_mut().enumerate() {
      if !buffer.is_empty() {
        flush_sub_part(&mut manager, part, buffer, &out.input_ty, ctx).await?;
      }
    }
    Ok(SpillOut {
      manager,
      seed_li,
      set: out.set.clone(),
      input_ty: out.input_ty.clone(),
      part: 0,
      part_end: SUB_PART_CNT,
      loaded: false,
      group_li: Vec::new(),
      cursor: 0,
      child: None,
      salt,
      depth: out.depth.saturating_add(1),
    })
  }

  /// Drains one spilled stage, recursively descending into overflow children.
  fn spill_next<'a, D: SqlDialect + 'a, P: SysViewHostSpi + 'a>(
    &'a self,
    out: &'a mut SpillOut,
    ctx: &'a mut ExecContext<D, P, B>,
  ) -> Pin<Box<impl Future<Output = Result<Option<DataChunk>>> + 'a>> {
    Box::pin(async move {
      loop {
        if out.child.is_some() {
          let next = {
            let child = out.child.as_mut().ok_or(Error::WorkMemExceeded)?;
            self.spill_next(child, ctx).await?
          };
          if next.is_some() {
            return Ok(next);
          }
          out.child = None;
          continue;
        }
        if out.cursor < out.group_li.len() {
          return self.emit_spill_chunk(out, ctx).map(Some);
        }
        if out.part >= out.part_end {
          out.seed_li.clear();
          out.seed_li.shrink_to_fit();
          out.group_li.clear();
          out.group_li.shrink_to_fit();
          return Ok(None);
        }
        let finished_part = out.part;
        self.load_spill_partition(out, ctx).await?;
        if out.child.is_none() {
          out.manager.drop_part(finished_part);
        }
        out.part = out.part.saturating_add(1);
        if out.cursor < out.group_li.len() || out.child.is_some() {
          continue;
        }
      }
    })
  }

  /// Emits one bounded batch from the current spilled stage.
  fn emit_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut SpillOut,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let end = out
      .cursor
      .saturating_add(DEFAULT_CHUNK_ROW_CNT)
      .min(out.group_li.len());
    let row_cnt = end.saturating_sub(out.cursor);
    let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), row_cnt);
    for (index, slot) in out.group_li[out.cursor..end].iter_mut().enumerate() {
      ctx.tick(out.cursor.saturating_add(index))?;
      let value = take(&mut slot.0);
      let state = take(&mut slot.1);
      self.push_group_output(&out.set, &value, &state, &mut chunk, ctx)?;
    }
    chunk.finish_row_cnt(row_cnt);
    out.cursor = end;
    Ok(chunk)
  }
}

/// Seals one buffered sub-partition into the recursive spill manager.
async fn flush_sub_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  part: usize,
  buffer: &mut Vec<DataRow>,
  input_ty: &[SqlType],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if buffer.is_empty() {
    return Ok(());
  }
  let Ok(part) = u16::try_from(part) else {
    buffer.clear();
    return Ok(());
  };
  let chunk = DataChunk::from_owned_row_li(input_ty.to_vec(), take(buffer))?;
  manager
    .write_run(part, &chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}
