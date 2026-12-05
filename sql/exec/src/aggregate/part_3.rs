fn sum_feed(
  int: &mut i128,
  dec: &mut Option<BigDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  value: &OwnedDatum,
) -> Result<()> {
  match value {
    OwnedDatum::Float4(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += f64::from(*raw);
    }
    OwnedDatum::Float8(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += *raw;
    }
    _ => {
      let Some(raw) = int_of(value) else {
        let exact = numeric_of(value)?;
        return match mode {
          SumMode::Float => {
            *float += exact.to_string().parse().unwrap_or(0.0);
            Ok(())
          }
          SumMode::Numeric => {
            if let Some(d) = dec.as_mut() {
              *d += exact;
            } else {
              *dec = Some(exact);
            }
            Ok(())
          }
          SumMode::Int => {
            *dec = Some(BigDecimal::from(*int) + exact);
            *mode = SumMode::Numeric;
            Ok(())
          }
        };
      };
      match mode {
        SumMode::Float => *float += raw as f64,
        SumMode::Numeric => {
          if let Some(d) = dec.as_mut() {
            *d += BigDecimal::from(raw);
          } else {
            *dec = Some(BigDecimal::from(raw));
          }
        }
        SumMode::Int => match int.checked_add(raw) {
          Some(total) => *int = total,
          None => {
            *dec = Some(BigDecimal::from(*int) + BigDecimal::from(raw));
            *mode = SumMode::Numeric;
          }
        },
      }
    }
  }
  Ok(())
}

fn sum_f64(int: i128, dec: Option<&BigDecimal>, float: f64, mode: SumMode) -> f64 {
  match mode {
    SumMode::Int => int as f64,
    SumMode::Numeric => dec.and_then(|d| d.to_string().parse().ok()).unwrap_or(0.0),
    SumMode::Float => float,
  }
}

/// Renders one `array_agg` result as a PostgreSQL array literal.
fn array_text(item_li: &[OwnedDatum]) -> String {
  let mut out = String::from("{");
  for (index, value) in item_li.iter().enumerate() {
    if index != 0 {
      out.push(',');
    }
    match value {
      OwnedDatum::Null => out.push_str("NULL"),
      OwnedDatum::Text(text) => {
        out.push('"');
        for ch in text.chars() {
          if ch == '"' || ch == '\\' {
            out.push('\\');
          }
          out.push(ch);
        }
        out.push('"');
      }
      other => out.push_str(&datum_text(other)),
    }
  }
  out.push('}');
  out
}

#[derive(Debug, Clone, Default)]
enum DistinctKind {
  #[default]
  Empty,
  Int(HashSet<i64>),
  Text(HashSet<LocalHipStr<'static>>),
  General(HashSet<SmallVec<[u8; 32]>>),
}

/// Type-specialized distinct-value filter for aggregate inputs.
#[derive(Debug, Clone, Default)]
pub(crate) struct DistinctSet {
  has_null: bool,
  kind: DistinctKind,
}

impl DistinctSet {
  fn insert(&mut self, value: &OwnedDatum, key_buf: &mut SmallVec<[u8; 32]>) -> Result<bool> {
    if value.is_null() {
      if self.has_null {
        return Ok(false);
      }
      self.has_null = true;
      return Ok(true);
    }
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = if exact_i64(value).is_some() {
        DistinctKind::Int(HashSet::default())
      } else if matches!(value, OwnedDatum::Text(_)) {
        DistinctKind::Text(HashSet::default())
      } else {
        DistinctKind::General(HashSet::default())
      };
    }
    match &mut self.kind {
      DistinctKind::Int(set) => {
        if let Some(int_val) = exact_i64(value) {
          return Ok(set.insert(int_val));
        }
      }
      DistinctKind::Text(set) => {
        if let OwnedDatum::Text(text) = value {
          if set.contains(text.as_str()) {
            return Ok(false);
          }
          return Ok(set.insert(text.clone()));
        }
      }
      DistinctKind::General(set) => {
        encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
        if set.contains(key_buf.as_slice()) {
          return Ok(false);
        }
        return Ok(set.insert(key_buf.clone()));
      }
      DistinctKind::Empty => {}
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    Ok(false)
  }

  /// Inserts one `(key, value)` pair, used by `jsonb_object_agg(DISTINCT ...)`.
  fn insert_pair(
    &mut self,
    key: &OwnedDatum,
    value: &OwnedDatum,
    key_buf: &mut SmallVec<[u8; 32]>,
  ) -> Result<bool> {
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = DistinctKind::General(HashSet::default());
    }
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    Ok(false)
  }

  fn upgrade_to_general(&mut self, key_buf: &mut SmallVec<[u8; 32]>) -> Result<()> {
    let prev = take(&mut self.kind);
    let mut general = HashSet::default();
    match prev {
      DistinctKind::Int(set) => {
        general.reserve(set.len());
        for val in set {
          let datum = OwnedDatum::Int8(val);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::Text(set) => {
        general.reserve(set.len());
        for text in set {
          let datum = OwnedDatum::Text(text);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::General(set) => {
        self.kind = DistinctKind::General(set);
        return Ok(());
      }
      DistinctKind::Empty => {}
    }
    self.kind = DistinctKind::General(general);
    Ok(())
  }
}

#[inline]
fn exact_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

type CompositeKeyBuf = SmallVec<[u8; 32]>;
type CompositeGroupLi = Vec<(Vec<OwnedDatum>, GroupState)>;
type CompositeGroupState<'a> = (
  &'a mut HashMap<CompositeKeyBuf, usize>,
  &'a mut CompositeGroupLi,
);
type SeededChunkRow<'a> = (&'a mut CompositeGroupLi, &'a [DataRow]);

struct CompositeRowCtx<'a> {
  set: &'a [usize],
  key_buf: &'a mut CompositeKeyBuf,
  distinct_key_buf: &'a mut CompositeKeyBuf,
  has_bound: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct GroupState {
  state_li: Vec<AggState>,
  distinct_li: Vec<Option<DistinctSet>>,
}

pub(crate) fn new_group_state(agg_li: &[AggSpec]) -> GroupState {
  GroupState {
    state_li: agg_li.iter().map(|agg| AggState::new(agg.func)).collect(),
    distinct_li: agg_li
      .iter()
      .map(|agg| agg.distinct.then(DistinctSet::default))
      .collect(),
  }
}

pub(crate) fn finalize_group_agg(
  agg_li: &[AggSpec],
  agg_ty_li: &[SqlType],
  state: &GroupState,
  out: &mut Vec<OwnedDatum>,
) -> Result<()> {
  for (agg_index, agg) in agg_li.iter().enumerate() {
    let ty = agg_ty_li
      .get(agg_index)
      .copied()
      .unwrap_or(SqlType::Numeric);
    let value = state
      .state_li
      .get(agg_index)
      .map_or(Ok(OwnedDatum::Null), |slot| {
        slot.finalize_typed(agg.func, ty, &agg.order_li)
      })?;
    out.push(value);
  }
  Ok(())
}

/// Hash aggregation with grouping sets and exact `DISTINCT`.
pub struct AggregateExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
  agg_li: Vec<AggSpec>,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl AggregateExec {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec>,
    group_col_li: Vec<usize>,
    grouping_set_li: Vec<Vec<usize>>,
    agg_li: Vec<AggSpec>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      group_col_li,
      grouping_set_li,
      agg_li,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
    let has_bound = any_bound_expr(&self.agg_li);
    let mut out = Vec::new();
    if self.grouping_set_li.len() <= 1 {
      let set = self
        .grouping_set_li
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      if set.is_empty() {
        let mut global = self.new_state();
        while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
          ctx.checkpoint().await?;
          for row in chunk.row_slice() {
            feed_group_row_opt(
              &self.agg_li,
              row,
              &mut global,
              &mut distinct_key_buf,
              has_bound,
              ctx,
            )?;
          }
        }
        out.push(self.build_group_output(&[], Vec::new(), &global)?);
      } else if set.len() == 1 {
        let group_slot = set[0];
        let key_ty = self
          .input
          .out_ty()
          .get(group_slot)
          .copied()
          .unwrap_or(SqlType::Unknown);
        let group_li = match key_ty {
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => {
            self
              .collect_single_int_group(ctx, group_slot, &mut distinct_key_buf, has_bound)
              .await?
          }
          SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name => {
            let trim = matches!(key_ty, SqlType::Char | SqlType::Bpchar);
            self
              .collect_single_text_group(ctx, group_slot, &mut distinct_key_buf, has_bound, trim)
              .await?
          }
          _ => {
            self
              .collect_composite_group(ctx, &set, &mut distinct_key_buf, has_bound)
              .await?
          }
        };
        out.reserve(group_li.len());
        for (group_value, state) in group_li {
          out.push(self.build_group_output(&set, group_value, &state)?);
        }
      } else {
        let group_li = self
          .collect_composite_group(ctx, &set, &mut distinct_key_buf, has_bound)
          .await?;
        out.reserve(group_li.len());
        for (group_value, state) in group_li {
          out.push(self.build_group_output(&set, group_value, &state)?);
        }
      }
      self.output_li = out;
      self.initialized = true;
      return Ok(());
    }

    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let set_li = self.grouping_set_li.clone();
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    for set in &set_li {
      ctx.checkpoint().await?;
      let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
      let mut group_li: Vec<(Vec<OwnedDatum>, GroupState)> = Vec::new();
      for row in &row_li {
        encode_row_key_into_small(row, set, &mut key_buf)?;
        let index = match group_map.get(key_buf.as_slice()) {
          Some(&index) => index,
          None => {
            let index = group_li.len();
            group_map.insert(key_buf.clone(), index);
            group_li.push((group_value_li(row, set)?, self.new_state()));
            index
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(
            &self.agg_li,
            row,
            state,
            &mut distinct_key_buf,
            has_bound,
            ctx,
          )?;
        }
      }
      if group_li.is_empty() && set.is_empty() {
        group_li.push((Vec::new(), self.new_state()));
      }
      for (group_value, state) in group_li {
        out.push(self.build_group_output(set, group_value, &state)?);
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  async fn collect_single_int_group<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    group_slot: usize,
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
  ) -> Result<Vec<(Vec<OwnedDatum>, GroupState)>> {
    let mut int_map: HashMap<Option<i64>, usize> = HashMap::default();
    let mut group_li: Vec<(Vec<OwnedDatum>, GroupState)> = Vec::new();
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      ensure_work_mem(
        group_li
          .len()
          .saturating_mul(self.out_ty.len().max(1))
          .saturating_mul(size_of::<OwnedDatum>()),
        ctx.work_mem,
      )?;
      let row_slice = chunk.row_slice();
      for (row_idx, row) in row_slice.iter().enumerate() {
        let datum = row.get(group_slot).unwrap_or(&OwnedDatum::Null);
        let key = if datum.is_null() {
          None
        } else if let Some(val) = exact_i64(datum) {
          Some(val)
        } else {
          return self
            .collect_composite_remaining_row(
              ctx,
              &[group_slot],
              distinct_key_buf,
              has_bound,
              (&mut group_li, &row_slice[row_idx..]),
            )
            .await;
        };
        let index = match int_map.get(&key) {
          Some(&index) => index,
          None => {
            let index = group_li.len();
            int_map.insert(key, index);
            group_li.push((vec![datum.clone()], self.new_state()));
            index
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(&self.agg_li, row, state, distinct_key_buf, has_bound, ctx)?;
        }
      }
    }
    Ok(group_li)
  }

  async fn collect_single_text_group<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    group_slot: usize,
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
    trim: bool,
  ) -> Result<CompositeGroupLi> {
    let mut text_map: HashMap<LocalHipStr<'static>, usize> = HashMap::default();
    let mut null_idx: Option<usize> = None;
    let mut group_li: CompositeGroupLi = Vec::new();
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      ensure_work_mem(
        group_li
          .len()
          .saturating_mul(self.out_ty.len().max(1))
          .saturating_mul(size_of::<OwnedDatum>()),
        ctx.work_mem,
      )?;
      let row_slice = chunk.row_slice();
      for (row_idx, row) in row_slice.iter().enumerate() {
        let datum = row.get(group_slot).unwrap_or(&OwnedDatum::Null);
        let index = match datum {
          OwnedDatum::Null => match null_idx {
            Some(idx) => idx,
            None => {
              let idx = group_li.len();
              null_idx = Some(idx);
              group_li.push((vec![OwnedDatum::Null], self.new_state()));
              idx
            }
          },
          OwnedDatum::Text(text) => {
            let key = if trim {
              let trimmed = text.as_str().trim_end_matches(' ');
              if trimmed.len() == text.len() {
                text.clone()
              } else {
                LocalHipStr::from(trimmed)
              }
            } else {
              text.clone()
            };
            match text_map.get(key.as_str()) {
              Some(&idx) => idx,
              None => {
                let idx = group_li.len();
                text_map.insert(key, idx);
                group_li.push((vec![datum.clone()], self.new_state()));
                idx
              }
            }
          }
          _ => {
            return self
              .collect_composite_remaining_row(
                ctx,
                &[group_slot],
                distinct_key_buf,
                has_bound,
                (&mut group_li, &row_slice[row_idx..]),
              )
              .await;
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(&self.agg_li, row, state, distinct_key_buf, has_bound, ctx)?;
        }
      }
    }
    Ok(group_li)
  }

  async fn collect_composite_remaining_row<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_key_buf: &mut CompositeKeyBuf,
    has_bound: bool,
    seeded: SeededChunkRow<'_>,
  ) -> Result<CompositeGroupLi> {
    let (existing, remaining_rows) = seeded;
    let mut group_map: HashMap<CompositeKeyBuf, usize> =
      HashMap::with_capacity(existing.len().saturating_add(16));
    let mut group_li: CompositeGroupLi = take(existing);
    let mut key_buf = CompositeKeyBuf::new();
    for (idx, (group_value, _)) in group_li.iter().enumerate() {
      encode_row_key_into_small(group_value, &[0], &mut key_buf)?;
      group_map.insert(key_buf.clone(), idx);
    }
    let mut row_ctx = CompositeRowCtx {
      set,
      key_buf: &mut key_buf,
      distinct_key_buf,
      has_bound,
    };
    for row in remaining_rows {
      self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx, ctx)?;
    }
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx, ctx)?;
      }
    }
    Ok(group_li)
  }

  async fn collect_composite_group<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_key_buf: &mut CompositeKeyBuf,
    has_bound: bool,
  ) -> Result<CompositeGroupLi> {
    let mut group_map: HashMap<CompositeKeyBuf, usize> = HashMap::default();
    let mut group_li: CompositeGroupLi = Vec::new();
    let mut key_buf = CompositeKeyBuf::with_capacity(set.len().saturating_mul(16));
    let mut row_ctx = CompositeRowCtx {
      set,
      key_buf: &mut key_buf,
      distinct_key_buf,
      has_bound,
    };
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx, ctx)?;
      }
    }
    Ok(group_li)
  }

  fn insert_composite_row<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &[OwnedDatum],
    group_li: CompositeGroupState<'_>,
    row_ctx: &mut CompositeRowCtx<'_>,
    ctx: &ExecContext<D, P>,
  ) -> Result<()> {
    let (group_map, group_li) = group_li;
    encode_row_key_into_small(row, row_ctx.set, row_ctx.key_buf)?;
    let index = match group_map.get(row_ctx.key_buf.as_slice()) {
      Some(&index) => index,
      None => {
        let index = group_li.len();
        group_map.insert(row_ctx.key_buf.clone(), index);
        group_li.push((group_value_li(row, row_ctx.set)?, self.new_state()));
        index
      }
    };
    if let Some((_, state)) = group_li.get_mut(index) {
      feed_group_row_opt(
        &self.agg_li,
        row,
        state,
        row_ctx.distinct_key_buf,
        row_ctx.has_bound,
        ctx,
      )?;
    }
    Ok(())
  }

  fn build_group_output(
    &self,
    set: &[usize],
    group_value: Vec<OwnedDatum>,
    state: &GroupState,
  ) -> Result<DataRow> {
    let mut row = Vec::with_capacity(self.out_ty.len());
    for col in &self.group_col_li {
      if set.contains(col) {
        let position = set.iter().position(|item| item == col).unwrap_or(0);
        row.push(
          group_value
            .get(position)
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      } else {
        row.push(OwnedDatum::Null);
      }
    }
    let agg_ty_slice = self.out_ty.get(self.group_col_li.len()..).unwrap_or(&[]);
    finalize_group_agg(&self.agg_li, agg_ty_slice, state, &mut row)?;
    Ok(row)
  }

  fn new_state(&self) -> GroupState {
    new_group_state(&self.agg_li)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &mut self.output_li[self.cursor..end] {
      row_li.push(take(row));
    }
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}
