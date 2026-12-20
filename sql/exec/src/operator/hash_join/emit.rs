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
    build_hit_li: Vec<Option<RowHandle>>,
    has_null_build: bool,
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
        has_null_build: false,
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
      has_null_build,
    } = self
    {
      if build_handle.is_none() {
        *has_null_build = true;
      }
      probe_phys_li.push(probe_phys);
      build_hit_li.push(build_handle);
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
fn chunk_phys_row(chunk: &DataChunk, logical_row: usize) -> Option<usize> {
  match chunk.sel_row_li() {
    None => (logical_row < chunk.physical_row_len()).then_some(logical_row),
    Some(sel_li) => sel_li.get(logical_row).map(|&idx| idx as usize),
  }
}

/// Fills `dst` with `row_cnt` SQL `NULL` slots.
fn push_null_many(dst: &mut ColumnVec, row_cnt: usize) -> Result<()> {
  for _ in 0..row_cnt {
    dst.push_null()?;
  }
  Ok(())
}

/// Gathers non-null typed slice values for one probe lane.
macro_rules! gather_typed_probe {
  ($dst:expr, $src:expr, $phys_li:expr, [$(($lane:ident, $push:ident)),+ $(,)?]) => {
    $(
      if let Some(val_li) = $src.$lane() {
        for &phys in $phys_li {
          let value = val_li.get(phys as usize).copied().ok_or(Error::RowWidth)?;
          $dst.$push(value)?;
        }
        return Ok(());
      }
    )+
  };
}

/// Gathers non-null typed slice values for one dense single-chunk build lane.
macro_rules! gather_typed_build_opt {
  ($dst:expr, $src:expr, $hit_li:expr, $has_null:expr, [$(($lane:ident, $push:ident)),+ $(,)?]) => {
    $(
      if let Some(val_li) = $src.$lane() {
        if !$has_null {
          for handle in $hit_li {
            if let Some(handle) = handle {
              let value = val_li.get(handle.row as usize).copied().ok_or(Error::RowWidth)?;
              $dst.$push(value)?;
            }
          }
        } else {
          for handle in $hit_li {
            match handle {
              Some(handle) => {
                let value = val_li.get(handle.row as usize).copied().ok_or(Error::RowWidth)?;
                $dst.$push(value)?;
              }
              None => $dst.push_null()?,
            }
          }
        }
        return Ok(true);
      }
    )+
  };
}

/// Gathers non-null typed slice values for one dense unmatched-build tail lane.
macro_rules! gather_typed_build_handle {
  ($dst:expr, $src:expr, $handle_li:expr, [$(($lane:ident, $push:ident)),+ $(,)?]) => {
    $(
      if let Some(val_li) = $src.$lane() {
        for handle in $handle_li {
          let value = val_li.get(handle.row as usize).copied().ok_or(Error::RowWidth)?;
          $dst.$push(value)?;
        }
        return Ok(());
      }
    )+
  };
}

/// Gathers `phys_li` from one physical probe lane into `dst`.
///
/// Non-null `int8`, `int4`, `float8` and `float4` lanes copy straight through
/// typed slice accessors without `Datum` tagging or null-bitmap checks.
fn gather_lane_from_phys(dst: &mut ColumnVec, src: &ColumnVec, phys_li: &[u32]) -> Result<()> {
  if src.null_word_li().is_none() && src.ty() == dst.ty() {
    gather_typed_probe!(
      dst,
      src,
      phys_li,
      [
        (i64_lane, push_i64),
        (i32_lane, push_i32),
        (f64_lane, push_f64),
        (f32_lane, push_f32),
      ]
    );
  }
  for &phys in phys_li {
    let value = src.datum(phys as usize).ok_or(Error::RowWidth)?;
    dst.push_datum(value)?;
  }
  Ok(())
}

/// Gathers one non-null dense build lane from `build_hit_li`.
///
/// Returns `true` when the typed fast path populated `dst`.
fn try_gather_dense_build_opt(
  dst: &mut ColumnVec,
  src: &ColumnVec,
  build_hit_li: &[Option<RowHandle>],
  has_null_build: bool,
) -> Result<bool> {
  if src.null_word_li().is_some() || src.ty() != dst.ty() {
    return Ok(false);
  }
  gather_typed_build_opt!(
    dst,
    src,
    build_hit_li,
    has_null_build,
    [
      (i64_lane, push_i64),
      (i32_lane, push_i32),
      (f64_lane, push_f64),
      (f32_lane, push_f32),
    ]
  );
  Ok(false)
}

impl<B: KvClient> HashJoinExec<B> {
  /// Materializes the buffered match indices into one columnar output batch.
  fn emit_match_buf(&self, probe_chunk: &DataChunk, match_buf: &MatchBuf) -> Result<DataChunk> {
    match match_buf {
      MatchBuf::ProbeOnly { probe_idx_li } => self.emit_probe_chunk(probe_chunk, probe_idx_li),
      MatchBuf::Joined {
        probe_phys_li,
        build_hit_li,
        has_null_build,
      } => self.emit_joined_chunk(probe_chunk, probe_phys_li, build_hit_li, *has_null_build),
    }
  }

  /// Selects matching probe rows for `Semi`, `Anti` and `AntiNullAware` joins.
  ///
  /// When the output schema matches the probe chunk schema, this delegates
  /// directly to [`DataChunk::select`].
  fn emit_probe_chunk(
    &self,
    probe_chunk: &DataChunk,
    probe_idx_li: &[usize],
  ) -> Result<DataChunk> {
    if self.out_ty.as_slice() == probe_chunk.col_ty() {
      return probe_chunk.select(probe_idx_li);
    }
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
      gather_lane_from_phys(&mut dst, src, &probe_phys_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Gathers probe columns first and then projected build columns column-by-column.
  fn emit_joined_chunk(
    &self,
    probe_chunk: &DataChunk,
    probe_phys_li: &[u32],
    build_hit_li: &[Option<RowHandle>],
    has_null_build: bool,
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
      gather_lane_from_phys(&mut dst, src, probe_phys_li)?;
      col_li.push(dst);
    }
    for build_col in 0..self.build_width {
      let out_col = self.probe_width.saturating_add(build_col);
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_lane(&mut dst, build_col, build_hit_li, has_null_build)?;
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
      push_null_many(&mut dst, row_cnt)?;
      col_li.push(dst);
    }
    for build_col in 0..self.build_width {
      let out_col = self.probe_width.saturating_add(build_col);
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_handles_lane(&mut dst, build_col, handle_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Gathers one original build column with projection and outer-join NULL padding.
  fn gather_build_lane(
    &self,
    dst: &mut ColumnVec,
    build_col: usize,
    build_hit_li: &[Option<RowHandle>],
    has_null_build: bool,
  ) -> Result<()> {
    let Some(stored) = self.build_col_map.get(build_col).copied().flatten() else {
      return push_null_many(dst, build_hit_li.len());
    };
    if self.build_chunk_li.len() == 1
      && let Some(build_chunk) = self.build_chunk_li.first()
      && build_chunk.sel_row_li().is_none()
      && let Some(src) = build_chunk.lane(stored)
    {
      if try_gather_dense_build_opt(dst, src, build_hit_li, has_null_build)? {
        return Ok(());
      }
      for handle in build_hit_li {
        match handle {
          Some(handle) => {
            let value = src.datum(handle.row as usize).unwrap_or(Datum::Null);
            dst.push_datum(value)?;
          }
          None => dst.push_null()?,
        }
      }
      return Ok(());
    }
    for handle in build_hit_li {
      match handle {
        Some(handle) => {
          let value = self
            .build_chunk_li
            .get(handle.chunk as usize)
            .and_then(|chunk| {
              let phys = chunk_phys_row(chunk, handle.row as usize)?;
              chunk.lane(stored)?.datum(phys)
            })
            .unwrap_or(Datum::Null);
          dst.push_datum(value)?;
        }
        None => dst.push_null()?,
      }
    }
    Ok(())
  }

  /// Gathers one original build column for unmatched build tail rows.
  fn gather_build_handles_lane(
    &self,
    dst: &mut ColumnVec,
    build_col: usize,
    handle_li: &[RowHandle],
  ) -> Result<()> {
    let Some(stored) = self.build_col_map.get(build_col).copied().flatten() else {
      return push_null_many(dst, handle_li.len());
    };
    if self.build_chunk_li.len() == 1
      && let Some(build_chunk) = self.build_chunk_li.first()
      && build_chunk.sel_row_li().is_none()
      && let Some(src) = build_chunk.lane(stored)
    {
      if src.null_word_li().is_none() && src.ty() == dst.ty() {
        gather_typed_build_handle!(
          dst,
          src,
          handle_li,
          [
            (i64_lane, push_i64),
            (i32_lane, push_i32),
            (f64_lane, push_f64),
            (f32_lane, push_f32),
          ]
        );
      }
      for handle in handle_li {
        let value = src.datum(handle.row as usize).unwrap_or(Datum::Null);
        dst.push_datum(value)?;
      }
      return Ok(());
    }
    for handle in handle_li {
      let value = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .and_then(|chunk| {
          let phys = chunk_phys_row(chunk, handle.row as usize)?;
          chunk.lane(stored)?.datum(phys)
        })
        .unwrap_or(Datum::Null);
      dst.push_datum(value)?;
    }
    Ok(())
  }
}
