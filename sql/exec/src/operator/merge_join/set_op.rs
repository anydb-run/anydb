// Set operation execution with exact duplicate handling.
/// Set operation over two inputs with exact duplicate handling.
pub struct SetOpExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  left: Box<PhysExec<B>>,
  right: Box<PhysExec<B>>,
  kind: SetOpKind,
  all: bool,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
  left_done: bool,
}

impl<B: KvClient> SetOpExec<B> {
  /// Creates the operator.
  pub fn new(
    left: Box<PhysExec<B>>,
    right: Box<PhysExec<B>>,
    kind: SetOpKind,
    all: bool,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      left,
      right,
      kind,
      all,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
      left_done: false,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let budget = ctx.work_mem.max(1);
    let left_row_li = collect_work_mem_async(&mut self.left, ctx, budget).await?;
    let left_byte = left_row_li
      .iter()
      .fold(0usize, |acc, row| acc.saturating_add(row_work_mem_byte(row)));
    let mut mem_guard = ctx.reserve_mem(left_byte)?;
    let remain = budget.saturating_sub(left_byte);
    if remain == 0 && left_byte > budget {
      return Err(Error::WorkMemExceeded);
    }
    let right_row_li = collect_work_mem_async(&mut self.right, ctx, remain.max(1)).await?;
    let right_byte = right_row_li
      .iter()
      .fold(0usize, |acc, row| acc.saturating_add(row_work_mem_byte(row)));
    let total_input_byte = left_byte.saturating_add(right_byte);
    ensure_work_mem(total_input_byte, budget)?;
    mem_guard.grow(right_byte)?;
    let width = self.out_ty.len();
    let key_li: Vec<usize> = (0..width).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut seen_byte = 0usize;
    let mut out = Vec::new();
    match self.kind {
      SetOpKind::Union => {
        for row in left_row_li.into_iter().chain(right_row_li) {
          let key = row_key(&row, &key_li)?;
          let key_cost = key
            .len()
            .saturating_add(size_of::<Vec<u8>>())
            .saturating_add(32);
          if self.all {
            out.push(row);
          } else if seen.insert(key) {
            seen_byte = seen_byte.saturating_add(key_cost);
            ensure_work_mem(total_input_byte.saturating_add(seen_byte), budget)?;
            mem_guard.grow(key_cost)?;
            out.push(row);
          }
        }
      }
      SetOpKind::Intersect => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          let key = row_key(row, &key_li)?;
          let key_cost = key
            .len()
            .saturating_add(size_of::<Vec<u8>>())
            .saturating_add(40);
          match right_cnt.get_mut(&key) {
            Some(cnt) => *cnt += 1,
            None => {
              seen_byte = seen_byte.saturating_add(key_cost);
              ensure_work_mem(total_input_byte.saturating_add(seen_byte), budget)?;
              mem_guard.grow(key_cost)?;
              right_cnt.insert(key, 1);
            }
          }
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              out.push(row);
            }
          } else if right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Except => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          let key = row_key(row, &key_li)?;
          let key_cost = key
            .len()
            .saturating_add(size_of::<Vec<u8>>())
            .saturating_add(40);
          match right_cnt.get_mut(&key) {
            Some(cnt) => *cnt += 1,
            None => {
              seen_byte = seen_byte.saturating_add(key_cost);
              ensure_work_mem(total_input_byte.saturating_add(seen_byte), budget)?;
              mem_guard.grow(key_cost)?;
              right_cnt.insert(key, 1);
            }
          }
        }
        for row in left_row_li {
          let key = row_key(&row, &key_li)?;
          if self.all {
            if let Some(cnt) = right_cnt.get_mut(&key)
              && *cnt > 0
            {
              *cnt -= 1;
              continue;
            }
            out.push(row);
          } else if !right_cnt.contains_key(&key) && seen.insert(key) {
            out.push(row);
          }
        }
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  /// Restarts both inputs and clears the set-operation output.
  pub fn reset(&mut self) -> Result<()> {
    self.left.reset()?;
    self.right.reset()?;
    self.initialized = false;
    self.output_li.clear();
    self.cursor = 0;
    self.left_done = false;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    // `UNION ALL` streams both inputs in O(1) space; no dedup set is needed.
    if self.kind == SetOpKind::Union && self.all {
      loop {
        if !self.left_done {
          match next_boxed(&mut self.left, ctx).await? {
            Some(chunk) if !chunk.is_empty() => return Ok(Some(chunk)),
            Some(_) => continue,
            None => self.left_done = true,
          }
        }
        // The pull hands off through a box because the child future is
        // type-recursive through `PhysExec::next_chunk`.
        return Box::pin(self.right.next_chunk(ctx)).await;
      }
    }
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    if self.cursor >= self.output_li.len() {
      self.output_li.clear();
      self.output_li.shrink_to_fit();
      self.cursor = 0;
    }
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }
}

impl<B: KvClient> ExecutorMeta for SetOpExec<B> {
  fn name(&self) -> &'static str {
    "SetOp"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
