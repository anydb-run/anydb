// Chunked row sources and nested sub-plans used by virtual and stored views.
//
// A virtual relation renders its rows chunk by chunk, so the scan leaf never
// holds the whole result. A stored view instead embeds the compiled sub-plan
// directly and pulls it in place, which avoids materializing the view body
// before the outer operator sees its first row.

/// Synchronous source of already converted executor rows.
///
/// The source owns its rendering state, so it can outlive the statement borrow
/// that built it and is reset by the leaf when a scan restarts.
pub trait RowChunkSource {
  /// Pulls the next bounded chunk, or `None` when the source is exhausted.
  ///
  /// # Errors
  ///
  /// Returns the render failure of the backing relation.
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>>;

  /// Restarts the source from its first chunk.
  fn reset(&mut self) {}
}

/// Scan leaf backed by a chunked synchronous row source.
pub struct ChunkRowsExec {
  out_ty: Vec<SqlType>,
  source: Box<dyn RowChunkSource>,
}

impl ChunkRowsExec {
  /// Wraps one source and its declared output types.
  #[must_use]
  pub fn new(out_ty: Vec<SqlType>, source: Box<dyn RowChunkSource>) -> Self {
    Self { out_ty, source }
  }

  /// Pulls one non-empty chunk.
  ///
  /// # Errors
  ///
  /// Returns the source failure or a chunk construction failure.
  pub async fn next_chunk<D: anydb_sql_dialect::SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    loop {
      match self.source.next_chunk()? {
        None => return Ok(None),
        Some(row_li) if row_li.is_empty() => {}
        Some(row_li) => {
          return DataChunk::from_owned_row_li(self.out_ty.clone(), row_li).map(Some);
        }
      }
    }
  }

  /// Restarts the underlying source.
  pub fn reset(&mut self) {
    self.source.reset();
  }
}

impl ExecutorMeta for ChunkRowsExec {
  fn name(&self) -> &'static str {
    "sysview_chunk"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Leaf that pulls an already compiled sub-plan in place.
pub struct NestedExec<B: KvClient> {
  inner: Box<PhysExec<B>>,
  out_ty: Vec<SqlType>,
}

impl<B: KvClient> NestedExec<B> {
  /// Embeds one compiled sub-plan with its declared output types.
  #[must_use]
  pub fn new(inner: PhysExec<B>, out_ty: Vec<SqlType>) -> Self {
    Self {
      inner: Box::new(inner),
      out_ty,
    }
  }

  /// Pulls one chunk from the embedded plan.
  ///
  /// # Errors
  ///
  /// Forwards the sub-plan failure.
  pub async fn next_chunk<D: anydb_sql_dialect::SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    self.inner.next_chunk(ctx).await
  }

  /// Restarts the embedded plan.
  pub fn reset(&mut self) -> Result<()> {
    self.inner.reset()
  }
}

impl<B: KvClient> ExecutorMeta for NestedExec<B> {
  fn name(&self) -> &'static str {
    "nested_view"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}


#[inline(never)]
#[cfg(debug_assertions)]
fn box_chunk<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut ChunkRowsExec,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_nested<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut NestedExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

impl<B: KvClient> ExecutorMeta for ScanExec<B> {
  fn name(&self) -> &'static str {
    match self {
      Self::Dag(_) => "TiKvDag",
      Self::Table(_) => "TableScan",
      Self::Point(_) => "PointGet",
      Self::IndexLookUp(exec) => {
        if exec.is_covering() {
          "IndexOnly"
        } else {
          "IndexLookUp"
        }
      }
      Self::IndexMerge(_) => "IndexMerge",
      Self::Sample(_) => "TableSample",
      Self::Virtual(_) => "VirtualSys",
      Self::Chunk(_) => "SysViewChunk",
      Self::Nested(_) => "NestedView",
    }
  }

  fn out_ty(&self) -> &[SqlType] {
    match self {
      Self::Dag(exec) => &exec.out_ty,
      Self::Table(exec) => &exec.out_ty,
      Self::Point(exec) => &exec.out_ty,
      Self::IndexLookUp(exec) => &exec.out_ty,
      Self::IndexMerge(exec) => &exec.out_ty,
      Self::Sample(exec) => &exec.out_ty,
      Self::Virtual(exec) => &exec.out_ty,
      Self::Chunk(exec) => exec.out_ty(),
      Self::Nested(exec) => exec.out_ty(),
    }
  }
}
