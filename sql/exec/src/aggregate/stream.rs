/// Streaming aggregation state for inputs already ordered by the group keys.
///
/// Retains only the current active group key and its accumulator state, so
/// memory usage is `O(1)` in the number of groups regardless of input size.
struct StreamAggState {
  /// Active grouping column indices.
  set: Vec<usize>,
  /// Encoded key of the currently open group, when one is open.
  prev_key: Option<SmallVec<[u8; 32]>>,
  /// Owned grouping column values of the currently open group.
  cur_value: Vec<OwnedDatum>,
  /// Accumulator state of the currently open group.
  cur_state: GroupState,
  /// Scratch buffer holding the encoded key of the current input row.
  cur_key: SmallVec<[u8; 32]>,
  /// Scratch buffer reused for canonical multi-column key encoding.
  raw_buf: SmallVec<[u8; 64]>,
  /// Scratch buffer reused for distinct-aggregate keys within the current group.
  distinct_buf: SmallVec<[u8; 32]>,
  /// Current buffered chunk being consumed row by row.
  pending: Option<DataChunk>,
  /// Next row index inside `pending`.
  row_cursor: usize,
  /// Whether the upstream input has reached EOF.
  eof: bool,
  /// Whether the final group (or empty global group) has already been emitted.
  done: bool,
}

impl StreamAggState {
  fn new(set: Vec<usize>, agg_li: &[AggSpec]) -> Self {
    Self {
      set,
      prev_key: None,
      cur_value: Vec::new(),
      cur_state: new_group_state(agg_li),
      cur_key: SmallVec::new(),
      raw_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      pending: None,
      row_cursor: 0,
      eof: false,
      done: false,
    }
  }
}

/// Whether `ty` has exact key equality aligned with its physical scan order.
///
/// Excludes floating-point types (`-0.0`/`+0.0`/`NaN`) and `Text` (whose locale
/// collation may disagree with binary order).
pub(crate) const fn stream_agg_key_ty_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::Oid
      | SqlType::Uuid
      | SqlType::Bytea
      | SqlType::Numeric
  )
}

impl<B: KvClient> AggregateExec<B> {
  /// Pulls the next batch of finalized groups in streaming `O(1)` memory mode.
  async fn next_stream_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.stream_state.is_none() {
      let set = self
        .grouping_set_li
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      self.stream_state = Some(StreamAggState::new(set, &self.agg_li));
    }
    let Some(mut state) = self.stream_state.take() else {
      return Ok(None);
    };
    if state.done {
      self.stream_state = Some(state);
      return Ok(None);
    }
    let res = self.drain_stream_chunk(&mut state, ctx).await;
    self.stream_state = Some(state);
    res
  }

  /// Fills up to [`DEFAULT_CHUNK_ROW_CNT`] finalized groups from the ordered stream.
  async fn drain_stream_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    state: &mut StreamAggState,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let work_mem = effective_work_mem(self.work_mem, ctx);
    let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), DEFAULT_CHUNK_ROW_CNT);
    let mut out_rows = 0usize;
    while out_rows < DEFAULT_CHUNK_ROW_CNT {
      if state.pending.is_none() && !state.eof {
        ctx.checkpoint().await?;
        match next_boxed(&mut self.input, ctx).await? {
          Some(chunk) => {
            if chunk.is_empty() {
              continue;
            }
            state.pending = Some(chunk);
            state.row_cursor = 0;
          }
          None => {
            state.eof = true;
          }
        }
      }
      if let Some(chunk) = state.pending.as_ref() {
        let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
        let row_len = chunk.row_len();
        let mut emitted_full = false;
        while state.row_cursor < row_len {
          let row_idx = state.row_cursor;
          state.row_cursor = state.row_cursor.saturating_add(1);
          ctx.tick(row_idx)?;
          chunk.datum_li_into(row_idx, &mut col_buf)?;
          if state.set.is_empty() {
            if state.prev_key.is_none() {
              state.prev_key = Some(SmallVec::new());
              state.cur_value.clear();
              state.cur_state = self.new_state();
            }
          } else {
            encode_group_key_into_small(
              &col_buf,
              &state.set,
              &mut state.cur_key,
              &mut state.raw_buf,
            )?;
            let same_group = state
              .prev_key
              .as_deref()
              .is_some_and(|prev| prev == state.cur_key.as_slice());
            if !same_group {
              if state.prev_key.is_some() {
                let value = take(&mut state.cur_value);
                let group_state = replace(&mut state.cur_state, self.new_state());
                self.push_group_output(&state.set, &value, &group_state, &mut out, ctx)?;
                out_rows = out_rows.saturating_add(1);
              } else {
                state.cur_state = self.new_state();
              }
              state.cur_value = group_value_of_col_li(&col_buf, &state.set)?;
              state.prev_key = Some(state.cur_key.clone());
            }
          }
          feed_group_row_opt(
            &self.agg_li,
            &col_buf,
            &mut state.cur_state,
            &mut state.distinct_buf,
            ctx,
          )?;
          if state.cur_state.byte() > work_mem || ctx.mem_pressure().should_spill() {
            return Err(Error::WorkMemExceeded);
          }
          if out_rows >= DEFAULT_CHUNK_ROW_CNT {
            emitted_full = true;
            break;
          }
        }
        if state.row_cursor >= row_len {
          state.pending = None;
          state.row_cursor = 0;
        }
        if emitted_full {
          break;
        }
      } else if state.eof {
        if state.prev_key.take().is_some() {
          let value = take(&mut state.cur_value);
          let group_state = take(&mut state.cur_state);
          self.push_group_output(&state.set, &value, &group_state, &mut out, ctx)?;
          out_rows = out_rows.saturating_add(1);
        } else if state.set.is_empty() && out_rows == 0 {
          let mut empty_state = self.new_state();
          init_empty_percentile(&self.agg_li, &mut empty_state, ctx)?;
          self.push_group_output(&state.set, &[], &empty_state, &mut out, ctx)?;
          out_rows = out_rows.saturating_add(1);
        }
        state.done = true;
        break;
      }
    }
    if out_rows == 0 {
      return Ok(None);
    }
    out.finish_row_cnt(out_rows);
    Ok(Some(out))
  }
}
