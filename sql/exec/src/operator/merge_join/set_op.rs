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
    let left_row_li = collect_work_mem_async(&mut self.left, ctx, ctx.work_mem).await?;
    let right_row_li = collect_work_mem_async(&mut self.right, ctx, ctx.work_mem).await?;
    let width = self.out_ty.len();
    let key_li: Vec<usize> = (0..width).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let mut out = Vec::new();
    match self.kind {
      SetOpKind::Union => {
        for row in left_row_li.into_iter().chain(right_row_li) {
          let key = row_key(&row, &key_li)?;
          if self.all || seen.insert(key) {
            out.push(row);
          }
        }
      }
      SetOpKind::Intersect => {
        let mut right_cnt: HashMap<Vec<u8>, usize> = HashMap::default();
        for row in &right_row_li {
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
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
          *right_cnt.entry(row_key(row, &key_li)?).or_insert(0) += 1;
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
      return Ok(None);
    }
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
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
