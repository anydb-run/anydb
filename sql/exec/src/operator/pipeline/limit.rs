use super::*;

/// Row limit with an optional offset.
pub struct LimitExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  limit: usize,
  offset: usize,
  /// Sort keys compared after the limit is reached for `WITH TIES`.
  ties: Option<Vec<SortKeySpec>>,
  skipped: usize,
  emitted: usize,
  /// Key of the last row kept inside the limit window.
  last_key: Option<DataRow>,
  /// Tail of the batch cut at the limit, kept for peer comparison.
  pending: Option<DataChunk>,
  done: bool,
}

impl<B: KvClient> LimitExec<B> {
  /// Creates the operator.
  pub const fn new(
    input: Box<PhysExec<B>>,
    out_ty: Vec<SqlType>,
    limit: usize,
    offset: usize,
  ) -> Self {
    Self {
      out_ty,
      input,
      limit,
      offset,
      ties: None,
      skipped: 0,
      emitted: 0,
      last_key: None,
      pending: None,
      done: false,
    }
  }

  /// Keeps peer rows whose sort keys equal the last row inside the window.
  pub fn with_ties(mut self, tie_key_li: Vec<SortKeySpec>) -> Self {
    self.ties = Some(tie_key_li);
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if self.limit == 0 {
      self.done = true;
      return Ok(None);
    }
    loop {
      ctx.checkpoint().await?;
      if self.emitted >= self.limit && self.ties.is_none() {
        self.done = true;
        return Ok(None);
      }
      let next = match self.pending.take() {
        Some(chunk) => Some(chunk),
        None => next_boxed(&mut self.input, ctx).await?,
      };
      let Some(mut chunk) = next else {
        self.done = true;
        return Ok(None);
      };
      if self.skipped < self.offset {
        let remaining = self.offset - self.skipped;
        if let Some(head) = chunk.split_off_front(remaining)? {
          self.skipped += head.row_len();
        }
        if self.skipped < self.offset {
          continue;
        }
      }
      if chunk.is_empty() {
        continue;
      }
      if self.emitted >= self.limit {
        let Some(key_li) = self.ties.as_deref() else {
          self.done = true;
          return Ok(None);
        };
        let Some(last_key) = self.last_key.as_deref() else {
          self.done = true;
          return Ok(None);
        };
        let mut keep_cnt = 0usize;
        for row in 0..chunk.row_len() {
          ctx.tick(row)?;
          let key = tie_key_of(&chunk, row, key_li)?;
          if cmp_key_row(&key, last_key, key_li) != Ordering::Equal {
            self.done = true;
            break;
          }
          keep_cnt = keep_cnt.saturating_add(1);
        }
        if keep_cnt == 0 {
          self.done = true;
          return Ok(None);
        }
        chunk.truncate(keep_cnt);
        return Ok(Some(chunk));
      }
      let allowed = self.limit - self.emitted;
      if self.ties.is_some() && chunk.row_len() > allowed {
        let Some(head) = chunk.split_off_front(allowed)? else {
          self.done = true;
          return Ok(None);
        };
        if let Some(key_li) = self.ties.as_deref()
          && self.emitted.saturating_add(head.row_len()) == self.limit
          && !head.is_empty()
        {
          self.last_key = Some(tie_key_of(&head, head.row_len() - 1, key_li)?);
        }
        self.emitted = self.emitted.saturating_add(head.row_len());
        if !chunk.is_empty() {
          self.pending = Some(chunk);
        }
        if head.is_empty() {
          continue;
        }
        return Ok(Some(head));
      }
      if chunk.row_len() > allowed {
        chunk.truncate(allowed);
      }
      if self.ties.is_some()
        && self.emitted.saturating_add(chunk.row_len()) == self.limit
        && let Some(key_li) = self.ties.as_deref()
        && !chunk.is_empty()
      {
        self.last_key = Some(tie_key_of(&chunk, chunk.row_len() - 1, key_li)?);
      }
      self.emitted += chunk.row_len();
      if chunk.is_empty() {
        continue;
      }
      return Ok(Some(chunk));
    }
  }

  /// Restarts the input scan and the limit counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.skipped = 0;
    self.emitted = 0;
    self.last_key = None;
    self.pending = None;
    self.done = false;
    Ok(())
  }
}

/// Extracts the peer-comparison key of one selected row.
fn tie_key_of(chunk: &DataChunk, row: usize, key_li: &[SortKeySpec]) -> Result<DataRow> {
  let mut out = Vec::with_capacity(key_li.len());
  for key in key_li {
    out.push(chunk.owned(row, key.col).ok_or(Error::RowWidth)?);
  }
  Ok(out)
}

impl<B: KvClient> ExecutorMeta for LimitExec<B> {
  fn name(&self) -> &'static str {
    "Limit"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Appends one key value in canonical hash-table encoding.
pub(super) trait KeySink {
  fn clear_buf(&mut self);
  fn push_byte(&mut self, b: u8);
  fn extend_slice(&mut self, slice: &[u8]);
}

impl KeySink for Vec<u8> {
  #[inline]
  fn clear_buf(&mut self) {
    self.clear();
  }
  #[inline]
  fn push_byte(&mut self, b: u8) {
    self.push(b);
  }
  #[inline]
  fn extend_slice(&mut self, slice: &[u8]) {
    self.extend_from_slice(slice);
  }
}
