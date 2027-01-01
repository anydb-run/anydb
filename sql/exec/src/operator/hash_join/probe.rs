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
      let (mut cursor, mut found) = if resume_cursor.is_done() {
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
        (self.bucket.chain_cursor(hash), false)
      } else {
        let state = (resume_cursor, resume_found);
        resume_cursor = ChainCursor::empty();
        resume_found = false;
        state
      };
      let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
      let probe_phys = probe_phys_u32 as usize;
      while !cursor.is_done() {
        if chain_tick & 63 == 0 {
          ctx.tick(chain_tick)?;
        }
        chain_tick = chain_tick.saturating_add(1);
        let Some(index) = cursor.next_in(&self.bucket) else {
          break;
        };
        let index = index as usize;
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
          let resume = if !cursor.is_done() {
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

  /// Inputs for one batched residual probe pass.
  fn probe_chunk_col_sync_residual<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    hash_li: &[Option<u64>],
    start: ProbeCursor,
    rf_applied: bool,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<ProbeBatch> {
    let mut scratch = self.residual_scratch.take().unwrap_or_default();
    scratch.clear_batch();
    let res = self.probe_chunk_col_sync_residual_inner(
      chunk,
      ResidualProbeArgs {
        hash_li,
        start,
        rf_applied,
      },
      &mut scratch,
      ctx,
    );
    scratch.clear_batch();
    self.residual_scratch = Some(scratch);
    res
  }

  /// Columnar probe path with residual filtering evaluated over candidate rows.
  ///
  /// Equi-key hits are batched across probe rows up to [`DEFAULT_CHUNK_ROW_CNT`],
  /// gathered into persistent scratch lanes for the residual columns, and
  /// filtered with the vector mask kernel before updating match state.
  fn probe_chunk_col_sync_residual_inner<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: &DataChunk,
    args: ResidualProbeArgs<'_>,
    scratch: &mut ResidualProbeScratch,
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
    let mut match_buf = MatchBuf::new(
      probe_only_kind,
      row_cnt.saturating_sub(args.start.probe_row),
    );
    let mut chain_tick = self.chain_tick;
    let rf_base = args.start.probe_row;
    let mut rf_pass_buf = [true; DEFAULT_CHUNK_ROW_CNT];
    let mut rf_pass_vec = Vec::new();
    let rf_pass = if !args.rf_applied
      && let Some(filter) = &self.filter
      && filter.is_enabled()
    {
      if single_key {
        probe_rf_slice(
          filter,
          args.hash_li,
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
    let mut probe_row = args.start.probe_row;
    let mut resume_cursor = args.start.cursor;
    let mut resume_found = args.start.found;
    while probe_row < row_cnt {
      scratch.cand_li.clear();
      scratch.probe_phys_li.clear();
      scratch.span_li.clear();
      let mut batch_worst_out = 0usize;
      let mut paused = false;
      {
        let matcher = ColKeyMatcher::new(
          chunk,
          &self.build_chunk_li,
          &key_pair_li,
          &self.flat_build_keys,
        );
        while probe_row < row_cnt
          && scratch.cand_li.len() < DEFAULT_CHUNK_ROW_CNT
          && match_buf.len().saturating_add(batch_worst_out) < DEFAULT_CHUNK_ROW_CNT
        {
          let (cursor, initial_found) = if resume_cursor.is_done() {
            ctx.tick(probe_row)?;
            let Some(hash) = args.hash_li[probe_row] else {
              if emit_unmatched_probe || self.kind == JoinKind::Anti {
                let phys = resolve_probe_phys(sel_li, probe_row)?;
                if scratch.span_li.is_empty() {
                  if self.kind == JoinKind::Anti {
                    match_buf.push_probe_only(probe_row);
                  } else {
                    match_buf.push_joined(phys, None);
                  }
                  if match_buf.is_full() {
                    self.chain_tick = chain_tick;
                    let out = self.emit_match_buf(chunk, &match_buf)?;
                    return Ok((
                      Some(out),
                      ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt),
                    ));
                  }
                } else {
                  let cand_pos = scratch.cand_li.len();
                  scratch.span_li.push(ResidualProbeSpan {
                    probe_row,
                    probe_phys_u32: phys,
                    cand_start: cand_pos,
                    cand_end: cand_pos,
                    initial_found: false,
                    completed: true,
                    end_cursor: ChainCursor::empty(),
                  });
                  batch_worst_out = batch_worst_out.saturating_add(1);
                }
              }
              probe_row = probe_row.saturating_add(1);
              continue;
            };
            let may_contain = rf_pass.is_none_or(|pass| pass[probe_row - rf_base]);
            if !may_contain {
              if emit_unmatched_probe || self.kind == JoinKind::Anti {
                let phys = resolve_probe_phys(sel_li, probe_row)?;
                if scratch.span_li.is_empty() {
                  if self.kind == JoinKind::Anti {
                    match_buf.push_probe_only(probe_row);
                  } else {
                    match_buf.push_joined(phys, None);
                  }
                  if match_buf.is_full() {
                    self.chain_tick = chain_tick;
                    let out = self.emit_match_buf(chunk, &match_buf)?;
                    return Ok((
                      Some(out),
                      ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt),
                    ));
                  }
                } else {
                  let cand_pos = scratch.cand_li.len();
                  scratch.span_li.push(ResidualProbeSpan {
                    probe_row,
                    probe_phys_u32: phys,
                    cand_start: cand_pos,
                    cand_end: cand_pos,
                    initial_found: false,
                    completed: true,
                    end_cursor: ChainCursor::empty(),
                  });
                  batch_worst_out = batch_worst_out.saturating_add(1);
                }
              }
              probe_row = probe_row.saturating_add(1);
              continue;
            }
            (self.bucket.chain_cursor(hash), false)
          } else {
            let state = (resume_cursor, resume_found);
            resume_cursor = ChainCursor::empty();
            resume_found = false;
            state
          };
          let probe_phys_u32 = resolve_probe_phys(sel_li, probe_row)?;
          let probe_phys = probe_phys_u32 as usize;
          let cand_start = scratch.cand_li.len();
          let mut next_cursor = cursor;
          while !next_cursor.is_done()
            && scratch.cand_li.len() < DEFAULT_CHUNK_ROW_CNT
            && match_buf.len().saturating_add(batch_worst_out) < DEFAULT_CHUNK_ROW_CNT
          {
            if chain_tick & 63 == 0 {
              ctx.tick(chain_tick)?;
            }
            chain_tick = chain_tick.saturating_add(1);
            let Some(index) = next_cursor.next_in(&self.bucket) else {
              break;
            };
            let index = index as usize;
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
            scratch.cand_li.push(ResidualCandidate { index, handle });
            scratch.probe_phys_li.push(probe_phys_u32);
            if !self.kind.emits_build_only() {
              batch_worst_out = batch_worst_out.saturating_add(1);
            }
          }
          let cand_end = scratch.cand_li.len();
          if cand_end > cand_start {
            let completed = next_cursor.is_done();
            scratch.span_li.push(ResidualProbeSpan {
              probe_row,
              probe_phys_u32,
              cand_start,
              cand_end,
              initial_found,
              completed,
              end_cursor: next_cursor,
            });
            if completed {
              probe_row = probe_row.saturating_add(1);
            } else {
              paused = true;
              break;
            }
          } else {
            if !initial_found && (emit_unmatched_probe || self.kind == JoinKind::Anti) {
              if scratch.span_li.is_empty() {
                if self.kind == JoinKind::Anti {
                  match_buf.push_probe_only(probe_row);
                } else {
                  match_buf.push_joined(probe_phys_u32, None);
                }
                if match_buf.is_full() {
                  self.chain_tick = chain_tick;
                  let out = self.emit_match_buf(chunk, &match_buf)?;
                  return Ok((
                    Some(out),
                    ProbeCursor::at_row(probe_row.saturating_add(1), row_cnt),
                  ));
                }
              } else {
                scratch.span_li.push(ResidualProbeSpan {
                  probe_row,
                  probe_phys_u32,
                  cand_start,
                  cand_end,
                  initial_found: false,
                  completed: true,
                  end_cursor: ChainCursor::empty(),
                });
                batch_worst_out = batch_worst_out.saturating_add(1);
              }
            }
            probe_row = probe_row.saturating_add(1);
          }
        }
      }
      if scratch.span_li.is_empty() {
        break;
      }
      self.residual_candidate_mask(chunk, scratch, ctx)?;
      let mut last_found = false;
      for span in &scratch.span_li {
        let mut found = span.initial_found;
        for row in span.cand_start..span.cand_end {
          if !bitmap_get(&scratch.mask, row) {
            continue;
          }
          found = true;
          let cand = scratch.cand_li[row];
          if self.kind.tracks_build_matches() {
            bitmap_set(&mut self.matched, cand.index);
          }
          if !probe_only_kind {
            match_buf.push_joined(span.probe_phys_u32, Some(cand.handle));
          }
          if short_circuit_match {
            break;
          }
        }
        if span.completed || (short_circuit_match && found) {
          match self.kind {
            JoinKind::Semi if found => match_buf.push_probe_only(span.probe_row),
            JoinKind::Anti if !found => match_buf.push_probe_only(span.probe_row),
            JoinKind::Left | JoinKind::Full if !found => {
              match_buf.push_joined(span.probe_phys_u32, None);
            }
            _ => {}
          }
        }
        last_found = found;
      }
      if paused && let Some(last_span) = scratch.span_li.last().copied() {
        if short_circuit_match && last_found {
          probe_row = last_span.probe_row.saturating_add(1);
          resume_cursor = ChainCursor::empty();
          resume_found = false;
        } else {
          probe_row = last_span.probe_row;
          resume_cursor = last_span.end_cursor;
          resume_found = last_found;
        }
      }
      if match_buf.is_full() {
        self.chain_tick = chain_tick;
        let out = self.emit_match_buf(chunk, &match_buf)?;
        let resume = if !resume_cursor.is_done() {
          Some(ProbeCursor {
            probe_row,
            cursor: resume_cursor,
            found: resume_found,
          })
        } else {
          ProbeCursor::at_row(probe_row, row_cnt)
        };
        return Ok((Some(out), resume));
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
    if let Some(scratch) = self.residual_scratch.as_mut() {
      scratch.reset();
    }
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

  /// Evaluates the residual over one candidate batch into `scratch.mask`.
  fn residual_candidate_mask<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    scratch: &mut ResidualProbeScratch,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    let total_width = self
      .probe_width
      .checked_add(self.build_width)
      .ok_or(Error::RowWidth)?;
    let row_cnt = scratch.cand_li.len();
    scratch.lane_map.clear();
    scratch.lane_map.resize(total_width, None);
    let ref_col_li = self.residual_col_li.as_deref().unwrap_or(&[]);
    let needs_build_cols = ref_col_li.iter().any(|&col| col >= self.probe_width);
    scratch.hit_li.clear();
    if needs_build_cols {
      scratch.hit_li.reserve(row_cnt);
      for cand in &scratch.cand_li {
        let build_chunk = self
          .build_chunk_li
          .get(cand.handle.chunk as usize)
          .ok_or(Error::RowWidth)?;
        let phys = chunk_phys_row_u32(build_chunk, cand.handle.row)?;
        scratch.hit_li.push(Some((cand.handle.chunk, phys)));
      }
    }
    for (lane_idx, &row_col) in ref_col_li.iter().enumerate() {
      let ty = if row_col < self.probe_width {
        probe_chunk
          .col_ty()
          .get(row_col)
          .copied()
          .ok_or(Error::RowWidth)?
      } else {
        let build_col = row_col.saturating_sub(self.probe_width);
        match self.build_col_map.get(build_col).copied().flatten() {
          Some(stored) => self
            .build_proj_ty
            .get(stored)
            .copied()
            .ok_or(Error::RowWidth)?,
          None => SqlType::Unknown,
        }
      };
      if let Some(existing) = scratch.lane_li.get_mut(lane_idx) {
        if existing.ty() == ty {
          existing.truncate(0);
        } else {
          *existing = ColumnVec::with_capacity(ty, row_cnt);
        }
      } else {
        scratch.lane_li.push(ColumnVec::with_capacity(ty, row_cnt));
      }
      if let Some(dst) = scratch.lane_li.get_mut(lane_idx) {
        if row_col < self.probe_width {
          let src = probe_chunk.lane(row_col).ok_or(Error::RowWidth)?;
          dst.gather_rows(src, &scratch.probe_phys_li)?;
        } else {
          let build_col = row_col.saturating_sub(self.probe_width);
          self.gather_build_lane(dst, build_col, &scratch.hit_li)?;
        }
      }
      if let Some(slot) = scratch.lane_map.get_mut(row_col) {
        *slot = Some(lane_idx);
      }
    }
    scratch.lane_li.truncate(ref_col_li.len());
    let view = ResidualJoinView {
      row_cnt,
      col_len: total_width,
      lane_map: &scratch.lane_map,
      lane_li: &scratch.lane_li,
    };
    let residual = self.residual.as_deref().ok_or(Error::RowWidth)?;
    if let Some(mask) = predicate_vector_mask(residual, &view, row_cnt)? {
      scratch.mask = mask;
    } else {
      let col_map = predicate_col_map(residual).and_then(|map| map);
      scratch.mask.clear();
      scratch.mask.resize(row_cnt.div_ceil(64), 0);
      let mut col_li: SmallVec<[Datum<'_>; 16]> = SmallVec::with_capacity(total_width);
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
          bitmap_set(&mut scratch.mask, row);
        }
      }
    }
    for lane in &mut scratch.lane_li {
      lane.truncate(0);
    }
    Ok(())
  }
}

/// Probe arguments bundled to keep helper arity bounded.
struct ResidualProbeArgs<'a> {
  hash_li: &'a [Option<u64>],
  start: ProbeCursor,
  rf_applied: bool,
}
