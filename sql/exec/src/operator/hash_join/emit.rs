// Columnar batch gather helpers for hash join probe and unmatched-build emission.

/// Bounded per-batch match index buffer collected before columnar gather.
///
/// The buffer is capped at [`DEFAULT_CHUNK_ROW_CNT`] so even a heavily
/// duplicated build key never allocates beyond one micro-batch.
enum MatchBuf {
  ProbeOnly {
    probe_idx_li: Vec<usize>,
  },
  Joined {
    probe_phys_li: Vec<u32>,
    build_hit_li: Vec<Option<(u32, u32)>>,
  },
}

impl MatchBuf {
  fn new(probe_only: bool, cap: usize) -> Self {
    let cap = cap.min(DEFAULT_CHUNK_ROW_CNT);
    if probe_only {
      Self::ProbeOnly {
        probe_idx_li: Vec::with_capacity(cap),
      }
    } else {
      Self::Joined {
        probe_phys_li: Vec::with_capacity(cap),
        build_hit_li: Vec::with_capacity(cap),
      }
    }
  }

  #[inline]
  fn len(&self) -> usize {
    match self {
      Self::ProbeOnly { probe_idx_li } => probe_idx_li.len(),
      Self::Joined { build_hit_li, .. } => build_hit_li.len(),
    }
  }

  #[inline]
  fn is_empty(&self) -> bool {
    self.len() == 0
  }

  #[inline]
  fn is_full(&self) -> bool {
    self.len() >= DEFAULT_CHUNK_ROW_CNT
  }

  #[inline]
  fn push_probe_only(&mut self, probe_row: usize) {
    if let Self::ProbeOnly { probe_idx_li } = self {
      probe_idx_li.push(probe_row);
    }
  }

  #[inline]
  fn push_joined(&mut self, probe_phys: u32, build_handle: Option<RowHandle>) {
    if let Self::Joined {
      probe_phys_li,
      build_hit_li,
    } = self
    {
      probe_phys_li.push(probe_phys);
      build_hit_li.push(build_handle.map(|handle| (handle.chunk, handle.row)));
    }
  }
}

/// Resolves one logical probe row index against the optional sparse selection.
#[inline]
fn resolve_probe_phys(sel_li: Option<&[u32]>, logical_row: usize) -> Result<u32> {
  match sel_li {
    None => u32::try_from(logical_row).map_err(|_| Error::ChunkOverflow),
    Some(sel_li) => sel_li.get(logical_row).copied().ok_or(Error::RowWidth),
  }
}

/// Resolves one logical row index inside a chunk to its physical lane index.
#[inline]
fn chunk_phys_row_u32(chunk: &DataChunk, logical_row: u32) -> Result<u32> {
  match chunk.sel_row_li() {
    None => {
      if (logical_row as usize) < chunk.physical_row_len() {
        Ok(logical_row)
      } else {
        Err(Error::RowWidth)
      }
    }
    Some(sel_li) => sel_li
      .get(logical_row as usize)
      .copied()
      .ok_or(Error::RowWidth),
  }
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Materializes the buffered match indices into one columnar output batch.
  fn emit_match_buf(&self, probe_chunk: &DataChunk, match_buf: &MatchBuf) -> Result<DataChunk> {
    match match_buf {
      MatchBuf::ProbeOnly { probe_idx_li } => self.emit_probe_chunk(probe_chunk, probe_idx_li),
      MatchBuf::Joined {
        probe_phys_li,
        build_hit_li,
      } => self.emit_joined_chunk(probe_chunk, probe_phys_li, build_hit_li),
    }
  }

  /// Selects matching probe rows for `Semi`, `Anti` and `AntiNullAware` joins.
  ///
  /// Every lane copies straight through [`ColumnVec::gather_rows`], avoiding
  /// per-row `Datum` boxing even when the output schema matches the probe chunk.
  fn emit_probe_chunk(&self, probe_chunk: &DataChunk, probe_idx_li: &[usize]) -> Result<DataChunk> {
    let row_cnt = probe_idx_li.len();
    let sel_li = probe_chunk.sel_row_li();
    let mut probe_phys_li = Vec::with_capacity(row_cnt);
    for &logical_row in probe_idx_li {
      probe_phys_li.push(resolve_probe_phys(sel_li, logical_row)?);
    }
    let mut col_li = Vec::with_capacity(self.out_ty.len());
    for (col, &ty) in self.out_ty.iter().enumerate() {
      let src = probe_chunk.lane(col).ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      dst.gather_rows(src, &probe_phys_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Gathers probe columns first and then projected build columns column-by-column.
  fn emit_joined_chunk(
    &self,
    probe_chunk: &DataChunk,
    probe_phys_li: &[u32],
    build_hit_li: &[Option<(u32, u32)>],
  ) -> Result<DataChunk> {
    let row_cnt = build_hit_li.len();
    let expected_width = self
      .probe_width
      .checked_add(self.build_width)
      .ok_or(Error::RowWidth)?;
    if self.out_ty.len() != expected_width {
      return Err(Error::RowWidth);
    }
    let mut col_li = Vec::with_capacity(expected_width);
    for col in 0..self.probe_width {
      let ty = self.out_ty.get(col).copied().ok_or(Error::RowWidth)?;
      let src = probe_chunk.lane(col).ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      dst.gather_rows(src, probe_phys_li)?;
      col_li.push(dst);
    }
    let resolved_opt = if self
      .build_chunk_li
      .iter()
      .any(|chunk| chunk.sel_row_li().is_some())
    {
      let mut resolved_li = Vec::with_capacity(row_cnt);
      for &hit in build_hit_li {
        match hit {
          None => resolved_li.push(None),
          Some((chunk_idx, logical_row)) => {
            let chunk = self
              .build_chunk_li
              .get(chunk_idx as usize)
              .ok_or(Error::RowWidth)?;
            resolved_li.push(Some((chunk_idx, chunk_phys_row_u32(chunk, logical_row)?)));
          }
        }
      }
      Some(resolved_li)
    } else {
      None
    };
    let hit_li = resolved_opt.as_deref().unwrap_or(build_hit_li);
    for build_col in 0..self.build_width {
      let out_col = self.probe_width.saturating_add(build_col);
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_lane(&mut dst, build_col, hit_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Gathers one unmatched-build tail batch with NULL-padded probe columns.
  fn emit_unmatched_build_chunk(&self, handle_li: &[RowHandle]) -> Result<DataChunk> {
    let row_cnt = handle_li.len();
    let expected_width = self
      .probe_width
      .checked_add(self.build_width)
      .ok_or(Error::RowWidth)?;
    if self.out_ty.len() != expected_width {
      return Err(Error::RowWidth);
    }
    let mut col_li = Vec::with_capacity(expected_width);
    for col in 0..self.probe_width {
      let ty = self.out_ty.get(col).copied().ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      dst.push_null_many(row_cnt)?;
      col_li.push(dst);
    }
    // Resolve sparse build selections once and group contiguous same-chunk runs
    // so each run dispatches straight to `ColumnVec::gather_rows`.
    let mut phys_li = Vec::with_capacity(row_cnt);
    let mut run_li: Vec<(u32, usize, usize)> = Vec::new();
    for handle in handle_li {
      let chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let phys = chunk_phys_row_u32(chunk, handle.row)?;
      let pos = phys_li.len();
      phys_li.push(phys);
      if let Some((last_chunk, _, end)) = run_li.last_mut()
        && *last_chunk == handle.chunk
      {
        *end = pos + 1;
      } else {
        run_li.push((handle.chunk, pos, pos + 1));
      }
    }
    for build_col in 0..self.build_width {
      let out_col = self.probe_width.saturating_add(build_col);
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_runs_lane(&mut dst, build_col, &phys_li, &run_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Gathers one original build column with projection and outer-join NULL padding.
  fn gather_build_lane(
    &self,
    dst: &mut ColumnVec,
    build_col: usize,
    hit_li: &[Option<(u32, u32)>],
  ) -> Result<()> {
    let Some(stored) = self.build_col_map.get(build_col).copied().flatten() else {
      return dst.push_null_many(hit_li.len());
    };
    if let [build_chunk] = self.build_chunk_li.as_slice() {
      let src = build_chunk.lane(stored).ok_or(Error::RowWidth)?;
      let one = [src];
      return dst.gather_opt_pairs(&one, hit_li);
    }
    let mut src_li = Vec::with_capacity(self.build_chunk_li.len());
    for chunk in &self.build_chunk_li {
      src_li.push(chunk.lane(stored).ok_or(Error::RowWidth)?);
    }
    dst.gather_opt_pairs(&src_li, hit_li)
  }

  /// Gathers one original build column from contiguous same-chunk physical runs.
  fn gather_build_runs_lane(
    &self,
    dst: &mut ColumnVec,
    build_col: usize,
    phys_li: &[u32],
    run_li: &[(u32, usize, usize)],
  ) -> Result<()> {
    let Some(stored) = self.build_col_map.get(build_col).copied().flatten() else {
      return dst.push_null_many(phys_li.len());
    };
    for &(chunk_idx, start, end) in run_li {
      let src = self
        .build_chunk_li
        .get(chunk_idx as usize)
        .ok_or(Error::RowWidth)?
        .lane(stored)
        .ok_or(Error::RowWidth)?;
      let run = phys_li.get(start..end).ok_or(Error::RowWidth)?;
      dst.gather_rows(src, run)?;
    }
    Ok(())
  }
}
