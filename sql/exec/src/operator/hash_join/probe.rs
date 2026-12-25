impl<B: ExecBackend> HashJoinExec<B> {
  /// Synchronous probe fast path for pure-column equi-joins without residual
  /// predicates or three-valued `NOT IN` NULL semantics.
  ///
  /// Eliminates the inner-loop `.await` state machine, collects bounded match
  /// index batches up to [`DEFAULT_CHUNK_ROW_CNT`], and gathers output columns
  /// in column-major order without per-row `datum_li_into` or cell dispatch.
  fn probe_chunk_col_sync<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    rf_applied: bool,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    if self.residual.is_some() {
      return self.probe_chunk_col_sync_residual(chunk, hash_li, start, rf_applied, ctx);
    }
    let mut key_pair_li: SmallVec<[(usize, usize); 4]> =
      SmallVec::with_capacity(self.probe_key_li.len());
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key) else {
        return Err(Error::RowWidth);
      };
      key_pair_li.push((*probe_col, *build_col));
    }
    let single_key = key_pair_li.len() == 1;
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_probe_col = key_pair_li.first().map(|(probe_col, _)| *probe_col);
    let probe_only_kind = matches!(
      self.kind,
      JoinKind::Semi | JoinKind::Anti | JoinKind::RightSemi | JoinKind::RightAnti
    );
    let short_circuit_match = matches!(self.kind, JoinKind::Semi | JoinKind::Anti);
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut chain_tick = self.chain_tick;
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if !rf_applied
      && let Some(filter) = &self.filter
      && filter.is_enabled()
    {
      if single_key {
        probe_rf_slice(
          filter,
          hash_li,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else if let Some(col) = key0_probe_col {
        let key0_hashes = if self.exact_int_hash {
          hash_exact_int_col_batch(chunk, col)?
        } else {
          hash_unified_col_batch(chunk, col, key0_ty)?
        };
        probe_rf_slice(
          filter,
          &key0_hashes,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else {
        None
      }
    } else {
      None
    };
    let matcher = ColKeyMatcher::new(
      chunk,
      &self.build_chunk_li,
      &key_pair_li,
      &self.flat_build_keys,
    );
    let mut probe_row = start.probe_row;
    let mut resume_cursor = start.cursor;
    let mut resume_found = start.found;
    while probe_row < row_cnt {
      let (mut cursor, mut found) = if resume_cursor == EMPTY_CHAIN {
        if probe_row & 63 == 0 {
          ctx.tick(probe_row)?;
        }
        let Some(hash) = hash_li[probe_row] else {
          match self.kind {
            JoinKind::Left | JoinKind::Full => {
              let phys = resolve_probe_phys(sel_li, probe_row)?;
              match_buf.push_joined(phys, None);
            }
            JoinKind::Anti => {
              match_buf.push_probe_only(probe_row);
            }
            _ => {}
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        };
        let may_contain = rf_pass.is_none_or(|pass| pass[probe_row - rf_base]);
        if !may_contain {
          if emit_unmatched_probe {
            let phys = resolve_probe_phys(sel_li, probe_row)?;
            match_buf.push_joined(phys, None);
          } else if self.kind == JoinKind::Anti {
            match_buf.push_probe_only(probe_row);
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        }
        (self.bucket.lookup(hash).unwrap_or(EMPTY_CHAIN), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = EMPTY_CHAIN;
        resume_found = false;
        state
      };
      let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
      let probe_phys = probe_phys_u32 as usize;
      while cursor != EMPTY_CHAIN {
        if chain_tick & 63 == 0 {
          ctx.tick(chain_tick)?;
        }
        chain_tick = chain_tick.saturating_add(1);
        let index = cursor as usize;
        cursor = self.bucket.next(cursor);
        if self.kind.emits_build_only() && bitmap_get(&self.matched, index) {
          continue;
        }
        let Some(handle) = matcher.matching_handle(
          probe_row,
          probe_phys,
          index,
          &self.build_handle_li,
          &self.build_chunk_li,
        )?
        else {
          continue;
        };
        found = true;
        if self.kind.tracks_build_matches() {
          bitmap_set(&mut self.matched, index);
        }
        if short_circuit_match {
          break;
        }
        match_buf.push_joined(probe_phys_u32, Some(handle));
        if match_buf.is_full() {
          self.chain_tick = chain_tick;
          let out = self.emit_match_buf(chunk, &match_buf)?;
          let resume = if cursor != EMPTY_CHAIN {
            Some(ProbeCursor {
              probe_row,
              cursor,
              found: true,
            })
          } else {
            ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt)
          };
          return Ok((Some(out), resume));
        }
      }
      match self.kind {
        JoinKind::Semi if found => match_buf.push_probe_only(probe_row),
        JoinKind::Anti if !found => match_buf.push_probe_only(probe_row),
        JoinKind::Left | JoinKind::Full if !found => {
          match_buf.push_joined(probe_phys_u32, None);
        }
        _ => {}
      }
      probe_row = probe_row.saturating_add(1);
      if match_buf.is_full() {
        self.chain_tick = chain_tick;
        let out = self.emit_match_buf(chunk, &match_buf)?;
        return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
      }
    }
    self.chain_tick = chain_tick;
    if match_buf.is_empty() {
      return Ok((None, None));
    }
    Ok((Some(self.emit_match_buf(chunk, &match_buf)?), None))
  }

  /// Columnar probe path with residual filtering evaluated over candidate rows.
  ///
  /// Equi-key hits are collected per probe row up to one bounded candidate
  /// batch, gathered into only the columns referenced by the residual, and
  /// filtered with the vector mask kernel before updating match state.
  fn probe_chunk_col_sync_residual<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    rf_applied: bool,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    let mut key_pair_li: SmallVec<[(usize, usize); 4]> =
      SmallVec::with_capacity(self.probe_key_li.len());
    for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
      let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key) else {
        return Err(Error::RowWidth);
      };
      key_pair_li.push((*probe_col, *build_col));
    }
    let single_key = key_pair_li.len() == 1;
    let key0_ty = self.key_ty_li.first().copied().unwrap_or(SqlType::Unknown);
    let key0_probe_col = key_pair_li.first().map(|(probe_col, _)| *probe_col);
    let probe_only_kind = matches!(
      self.kind,
      JoinKind::Semi
        | JoinKind::Anti
        | JoinKind::AntiNullAware
        | JoinKind::RightSemi
        | JoinKind::RightAnti
    );
    let short_circuit_match = matches!(
      self.kind,
      JoinKind::Semi | JoinKind::Anti | JoinKind::AntiNullAware
    );
    let emit_unmatched_probe = matches!(self.kind, JoinKind::Left | JoinKind::Full);
    let row_cnt = chunk.row_len();
    let sel_li = chunk.sel_row_li();
    let mut match_buf = MatchBuf::new(probe_only_kind, row_cnt.saturating_sub(start.probe_row));
    let mut chain_tick = self.chain_tick;
    let rf_base = start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if !rf_applied
      && let Some(filter) = &self.filter
      && filter.is_enabled()
    {
      if single_key {
        probe_rf_slice(
          filter,
          hash_li,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else if let Some(col) = key0_probe_col {
        let key0_hashes = if self.exact_int_hash {
          hash_exact_int_col_batch(chunk, col)?
        } else {
          hash_unified_col_batch(chunk, col, key0_ty)?
        };
        probe_rf_slice(
          filter,
          &key0_hashes,
          rf_base,
          row_cnt,
          &mut rf_pass_buf,
          &mut rf_pass_vec,
        )
      } else {
        None
      }
    } else {
      None
    };
    let matcher = ColKeyMatcher::new(
      chunk,
      &self.build_chunk_li,
      &key_pair_li,
      &self.flat_build_keys,
    );
    let cand_limit = DEFAULT_CHUNK_ROW_CNT.saturating_sub(1).max(1);
    let mut cand_li = Vec::with_capacity(cand_limit.min(64));
    let mut probe_row = start.probe_row;
    let mut resume_cursor = start.cursor;
    let mut resume_found = start.found;
    while probe_row < row_cnt {
      let (mut cursor, mut found) = if resume_cursor == EMPTY_CHAIN {
        ctx.tick(probe_row)?;
        let Some(hash) = hash_li[probe_row] else {
          match self.kind {
            JoinKind::Left | JoinKind::Full => {
              let phys = resolve_probe_phys(sel_li, probe_row)?;
              match_buf.push_joined(phys, None);
            }
            JoinKind::Anti => match_buf.push_probe_only(probe_row),
            _ => {}
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        };
        let may_contain = rf_pass.is_none_or(|pass| pass[probe_row - rf_base]);
        if !may_contain {
          if emit_unmatched_probe {
            let phys = resolve_probe_phys(sel_li, probe_row)?;
            match_buf.push_joined(phys, None);
          } else if self.kind == JoinKind::Anti {
            match_buf.push_probe_only(probe_row);
          }
          probe_row = probe_row.saturating_add(1);
          if match_buf.is_full() {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
          }
          continue;
        }
        (self.bucket.lookup(hash).unwrap_or(EMPTY_CHAIN), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = EMPTY_CHAIN;
        resume_found = false;
        state
      };
      let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
      let probe_phys = probe_phys_u32 as usize;
      loop {
        let mut next_cursor = cursor;
        cand_li.clear();
        while next_cursor != EMPTY_CHAIN && cand_li.len() < cand_limit {
          if chain_tick & 63 == 0 {
            ctx.tick(chain_tick)?;
          }
          chain_tick = chain_tick.saturating_add(1);
          let index = next_cursor as usize;
          next_cursor = self.bucket.next(next_cursor);
          if self.kind.emits_build_only() && bitmap_get(&self.matched, index) {
            continue;
          }
          let Some(handle) = matcher.matching_handle(
            probe_row,
            probe_phys,
            index,
            &self.build_handle_li,
            &self.build_chunk_li,
          )?
          else {
            continue;
          };
          cand_li.push(ResidualCandidate { index, handle });
        }
        if cand_li.is_empty() {
          if next_cursor == EMPTY_CHAIN {
            break;
          }
          cursor = next_cursor;
          continue;
        }
        let mask =
          self.residual_candidate_mask(chunk, probe_phys_u32, &cand_li, ctx)?;
        let pass_cnt = (0..cand_li.len())
          .filter(|&row| residual_mask_get(&mask, row))
          .count();
        if !match_buf.is_empty() && match_buf.len().saturating_add(pass_cnt) > cand_limit {
          self.chain_tick = chain_tick;
          let out = self.emit_match_buf(chunk, &match_buf)?;
          return Ok((
            Some(out),
            Some(ProbeCursor {
              probe_row,
              cursor,
              found,
            }),
          ));
        }
        let mut short_stop = false;
        for (row, cand) in cand_li.iter().enumerate() {
          if !residual_mask_get(&mask, row) {
            continue;
          }
          found = true;
          if self.kind.tracks_build_matches() {
            bitmap_set(&mut self.matched, cand.index);
          }
          if !probe_only_kind {
            match_buf.push_joined(probe_phys_u32, Some(cand.handle));
          }
          if short_circuit_match {
            short_stop = true;
            break;
          }
        }
        if short_stop {
          break;
        }
        cursor = next_cursor;
        if cursor != EMPTY_CHAIN {
          if match_buf.len() >= cand_limit {
            self.chain_tick = chain_tick;
            let out = self.emit_match_buf(chunk, &match_buf)?;
            return Ok((
              Some(out),
              Some(ProbeCursor {
                probe_row,
                cursor,
                found,
              }),
            ));
          }
          continue;
        }
        break;
      }
      match self.kind {
        JoinKind::Semi if found => match_buf.push_probe_only(probe_row),
        JoinKind::Anti if !found => match_buf.push_probe_only(probe_row),
        JoinKind::Left | JoinKind::Full if !found => {
          match_buf.push_joined(probe_phys_u32, None);
        }
        _ => {}
      }
      probe_row = probe_row.saturating_add(1);
      if match_buf.is_full() {
        self.chain_tick = chain_tick;
        let out = self.emit_match_buf(chunk, &match_buf)?;
        return Ok((Some(out), ProbeCursor::at_row(probe_row, row_cnt)));
      }
    }
    self.chain_tick = chain_tick;
    if match_buf.is_empty() {
      return Ok((None, None));
    }
    Ok((Some(self.emit_match_buf(chunk, &match_buf)?), None))
  }

  /// Precomputes the row columns read by the residual predicate.
  fn prepare_residual_cols(&mut self) {
    if let Some(pred) = self.residual.as_deref() {
      let mut mark = vec![false; self.probe_width.saturating_add(self.build_width)];
      collect_residual_row_cols(pred, &mut mark);
      self.residual_col_li = Some(
        mark
          .iter()
          .enumerate()
          .filter_map(|(col, needed)| needed.then_some(col))
          .collect(),
      );
    } else {
      self.residual_col_li = None;
    }
  }

  /// Evaluates the residual over one candidate batch without materializing rows.
  fn residual_candidate_mask<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_phys_u32: u32,
    cand_li: &[ResidualCandidate],
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Vec<u64>> {
    let total_width = self
      .probe_width
      .checked_add(self.build_width)
      .ok_or(Error::RowWidth)?;
    let row_cnt = cand_li.len();
    let mut lane_map = vec![None; total_width];
    let mut lane_li = Vec::with_capacity(
      self
        .residual_col_li
        .as_ref()
        .map_or(0, Vec::len),
    );
    let mut hit_li = Vec::with_capacity(row_cnt);
    for cand in cand_li {
      let build_chunk = self
        .build_chunk_li
        .get(cand.handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let phys = chunk_phys_row_u32(build_chunk, cand.handle.row)?;
      hit_li.push(Some((cand.handle.chunk, phys)));
    }
    let probe_phys_li = vec![probe_phys_u32; row_cnt];
    let ref_col_li = self.residual_col_li.as_deref().unwrap_or(&[]);
    for &row_col in ref_col_li {
      let lane = if row_col < self.probe_width {
        let ty = probe_chunk
          .col_ty()
          .get(row_col)
          .copied()
          .ok_or(Error::RowWidth)?;
        let src = probe_chunk.lane(row_col).ok_or(Error::RowWidth)?;
        let mut dst = ColumnVec::with_capacity(ty, row_cnt);
        dst.gather_rows(src, &probe_phys_li)?;
        dst
      } else {
        let build_col = row_col.saturating_sub(self.probe_width);
        let ty = match self.build_col_map.get(build_col).copied().flatten() {
          Some(stored) => self
            .build_proj_ty
            .get(stored)
            .copied()
            .ok_or(Error::RowWidth)?,
          None => SqlType::Unknown,
        };
        let mut dst = ColumnVec::with_capacity(ty, row_cnt);
        self.gather_build_lane(&mut dst, build_col, &hit_li)?;
        dst
      };
      let lane_idx = lane_li.len();
      lane_li.push(lane);
      lane_map[row_col] = Some(lane_idx);
    }
    let view = ResidualJoinView {
      row_cnt,
      col_len: total_width,
      lane_map,
      lane_li,
    };
    let residual = self.residual.as_deref().ok_or(Error::RowWidth)?;
    if let Some(mask) = predicate_vector_mask(residual, &view, row_cnt)? {
      return Ok(mask);
    }
    let col_map = predicate_col_map(residual).and_then(|map| map);
    let mut mask = vec![0_u64; row_cnt.div_ceil(64)];
    let mut col_li = Vec::with_capacity(total_width);
    for row in 0..row_cnt {
      ctx.tick(row)?;
      col_li.clear();
      for col in 0..total_width {
        let row_col = col_map
          .as_ref()
          .and_then(|map| map.get(col))
          .copied()
          .and_then(|mapped| usize::try_from(mapped).ok())
          .unwrap_or(col);
        col_li.push(view.datum(row_col, row));
      }
      if residual.holds_with_col_li_in(&[], &col_li, ctx)? {
        residual_mask_set(&mut mask, row);
      }
    }
    Ok(mask)
  }
}
