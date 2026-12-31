const AGG_PART_CNT: u16 = 16;

/// Batches raw input rows per hash partition before sealing a spill run.
struct AggPartitionSpiller {
  part_buf_li: Vec<Option<DataChunk>>,
  flush_row_cnt: usize,
  flush_byte: usize,
}

impl AggPartitionSpiller {
  fn new(work_mem: usize, seed_byte: usize) -> Self {
    let flush_row_cnt = (work_mem / (usize::from(AGG_PART_CNT) * 64)).clamp(64, 4_096);
    let remaining = work_mem.saturating_sub(seed_byte).max(1);
    let flush_byte = (remaining / usize::from(AGG_PART_CNT)).max(1);
    Self {
      part_buf_li: vec![None; usize::from(AGG_PART_CNT)],
      flush_row_cnt,
      flush_byte,
    }
  }

  async fn push_chunk<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    set: &[usize],
    chunk: &DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(AGG_PART_CNT)];
    let mut col_li = Vec::with_capacity(chunk.col_len());
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    let mut raw_buf = SmallVec::<[u8; 64]>::new();
    for index in 0..chunk.row_len() {
      chunk.datum_li_into(index, &mut col_li)?;
      encode_col_key_into_small(&col_li, set, &mut key_buf, &mut raw_buf)?;
      // The partition count is a compile-time constant, so the quotient is a
      // valid `u16` partition index without a fallible conversion.
      let part = (ihash::hash64(key_buf.as_slice()) % u64::from(AGG_PART_CNT)) as usize;
      if let Some(slot) = part_li.get_mut(part) {
        slot.push(index);
      }
    }
    for (part, index_li) in part_li.iter().enumerate() {
      if index_li.is_empty() {
        continue;
      }
      let part_chunk = chunk.select(index_li)?;
      let flush_now = match self.part_buf_li.get_mut(part) {
        Some(Some(buf)) => {
          buf.append(&part_chunk)?;
          buf.row_len() >= self.flush_row_cnt || buf.byte_len() >= self.flush_byte
        }
        Some(slot @ None) => {
          let full =
            part_chunk.row_len() >= self.flush_row_cnt || part_chunk.byte_len() >= self.flush_byte;
          *slot = Some(part_chunk);
          full
        }
        None => false,
      };
      if flush_now && let Some(buf) = self.part_buf_li.get_mut(part).and_then(Option::take) {
        manager
          .write_run(part as u16, &buf, RunFilterKind::None, ctx)
          .await?;
      }
    }
    Ok(())
  }

  async fn finish<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..self.part_buf_li.len() {
      if let Some(buf) = self.part_buf_li[part].take()
        && !buf.is_empty()
      {
        manager
          .write_run(part as u16, &buf, RunFilterKind::None, ctx)
          .await?;
      }
    }
    Ok(())
  }
}

/// Whether any aggregate slot can grow without bound inside one group.
fn agg_state_unbounded(agg_li: &[AggSpec]) -> bool {
  agg_li.iter().any(|agg| {
    agg.distinct
      || matches!(
        agg.func,
        AggFunc::StringAgg
          | AggFunc::ArrayAgg
          | AggFunc::JsonbAgg
          | AggFunc::JsonbObjectAgg
          | AggFunc::JsonAgg
          | AggFunc::JsonObjectAgg
          | AggFunc::PercentileCont
          | AggFunc::PercentileDisc
      )
  })
}
