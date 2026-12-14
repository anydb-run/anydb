use anydb_kv::ExecNode;

/// Maximum handles remembered by the streamed index dedupe window.
///
/// Index entries arrive ordered by key, so a repeated handle is normally close
/// to its previous occurrence. A fixed window keeps memory flat on an index with
/// millions of entries; an evicted handle can only be seen again if the index
/// itself is inconsistent.
const INDEX_DEDUPE_CAP: usize = 4096;

/// One local index entry and its row handle.
type LocalIndexRow = (Vec<u8>, Handle);
/// One DAG index row key and its row handle; the key is present when merging.
type DagIndexRow = (Option<Vec<u8>>, Handle);

/// Bounded first-seen dedupe for streamed index handles.
struct BoundedDedupe {
  seen: HashSet<Vec<u8>>,
  order: VecDeque<Vec<u8>>,
  cap: usize,
}

impl BoundedDedupe {
  /// Creates a window holding at most `cap` handles.
  fn new(cap: usize) -> Self {
    Self {
      seen: HashSet::default(),
      order: VecDeque::new(),
      cap: cap.max(1),
    }
  }

  /// Records one handle and reports whether it was new inside the window.
  fn insert(&mut self, key: Vec<u8>) -> bool {
    if !self.seen.insert(key.clone()) {
      return false;
    }
    self.order.push_back(key);
    if self.order.len() > self.cap
      && let Some(evicted) = self.order.pop_front()
    {
      self.seen.remove(&evicted);
    }
    true
  }
}

/// Streaming index side of a two-stage lookup.
struct IndexSide<B: KvClient = TiKvClient> {
  spec: IndexSpec,
  meta: anydb_catalog::IndexMeta,
  pk_col_li: Vec<ColId>,
  start: Vec<u8>,
  stop: Vec<u8>,
  /// Range the side was built with; pagination walks `start` forward, so a
  /// re-execution restores it from here.
  origin_start: Vec<u8>,
  origin_stop: Vec<u8>,
  reverse: bool,
  dedupe: bool,
  seen: BoundedDedupe,
  page_size: usize,
  max_page_size: usize,
  done: bool,
  /// Shared coprocessor client used when the index side runs as a DAG.
  copr: Option<Rc<CoprClient<B>>>,
  /// Compiled `IndexScan` DAG, built on the first page.
  plan: Option<DagPlan>,
  /// Page stream of the compiled DAG.
  stream: Option<CoprStream<B>>,
  /// Output fields of the DAG response.
  field_li: Vec<FieldType>,
  /// Declared types of the DAG output columns.
  out_ty: Vec<SqlType>,
  /// Number of leading index key columns in the DAG output.
  key_cnt: usize,
  /// Whether the local index write set was merged into this side.
  local_ready: bool,
  /// Live local index entries, sorted in scan direction.
  local_add_li: Vec<LocalIndexRow>,
  /// Local index entries deleted after the snapshot.
  local_del_li: HashSet<Vec<u8>>,
  /// Next local entry to merge.
  local_pos: usize,
  /// DAG rows buffered for the ordered merge.
  dag_buf: VecDeque<DagIndexRow>,
  /// Whether the DAG stream reached its end.
  dag_done: bool,
}

/// Builds a storage handle from the typed key values of one index row.
fn typed_handle(ty_li: &[SqlType], val_li: &[OwnedDatum]) -> Option<Handle> {
  if let ([ty], [val]) = (ty_li, val_li) {
    return pk_handle_of_value(val, *ty).ok();
  }
  let mut buf = IndexKeyBuf::with_capacity(ty_li.len() * 12);
  for (ty, val) in ty_li.iter().zip(val_li) {
    encode_pk_col_bytes(val, *ty, &mut buf)?;
  }
  Some(Handle::Common(buf.into_vec()))
}

/// Returns whether TiKV `IndexScanExecutor` can decode all key columns of `index`.
fn index_supports_copr(table: &TableMeta, index: &IndexMeta) -> bool {
  if table.scope_id.is_some() {
    return false;
  }
  let mut key_type_li = Vec::with_capacity(index.key_col_li.len());
  for &cid in &index.key_col_li {
    let Some(col) = table.column(cid) else {
      return false;
    };
    key_type_li.push(col.pg_type);
  }
  supports_tikv_index_pushdown_type_li(index, &key_type_li)
}

impl<B: KvClient> IndexSide<B> {
  /// Loads the transaction's local index writes in scan order.
  fn prepare_local(&mut self, txn: &SqlTxn<B>) -> Result<()> {
    self.local_ready = true;
    for (key, handle) in txn.local_index_delta_li(&self.spec)? {
      match handle {
        Some(handle)
          if key >= self.origin_start
            && (self.origin_stop.is_empty() || key < self.origin_stop) =>
        {
          self.local_add_li.push((key, handle));
        }
        Some(_) => {}
        None => {
          self.local_del_li.insert(key);
        }
      }
    }
    if self.reverse {
      self.local_add_li.reverse();
    }
    Ok(())
  }

  /// Whether a pushed DAG can serve this side with the local write set.
  fn can_use_dag(&self) -> bool {
    self.copr.is_some()
      && (self.local_add_li.is_empty() && self.local_del_li.is_empty()
        || (self.meta.expr_raw.is_none() && self.meta.pred_raw.is_none()))
  }

  /// Whether the merge needs the DAG index key of each row.
  fn needs_dag_key(&self) -> bool {
    !self.local_add_li.is_empty() || !self.local_del_li.is_empty()
  }

  /// Restarts the local merge state for a new execution.
  fn reset_local(&mut self) {
    self.local_ready = false;
    self.local_add_li.clear();
    self.local_del_li.clear();
    self.local_pos = 0;
    self.dag_buf.clear();
    self.dag_done = false;
  }

  /// Rebuilds the index key of one plain DAG row.
  ///
  /// The merge only runs for indexes without expression or partial predicates,
  /// so every key column is present in the DAG output.
  fn row_index_key(&self, row: &CoprRowRef, handle: &Handle) -> Result<Vec<u8>> {
    let mut key_row = anydb_index::Row::new();
    for (pos, col_id) in self.meta.key_col_li.iter().enumerate() {
      let Some(value) = row.col_li.get(pos) else {
        return Err(Error::Invalid("DAG index row is missing a key column"));
      };
      let Some(ty) = self.out_ty.get(pos) else {
        return Err(Error::Invalid("DAG index row has no key type"));
      };
      key_row = key_row.with_field(*col_id, copr_value(value, *ty)?);
    }
    self
      .spec
      .key_of(&key_row, handle)?
      .ok_or(Error::Invalid("DAG index row is rejected by its index"))
  }

  /// Builds the `IndexScan` DAG of this index side.
  ///
  /// The plan requests the index key columns followed by the handle columns,
  /// so one response carries everything needed to rebuild the storage handle.
  /// An integer primary key uses TiKV's synthetic handle column (`-1`) because
  /// it is not stored inside a secondary index entry.
  fn dag_plan(&mut self, table: &TableMeta) -> Result<Option<DagPlan>> {
    if self.copr.is_none() || !index_supports_copr(table, &self.meta) {
      return Ok(None);
    }
    let index = &self.meta;
    let (column_info_li, out_ty, primary_wire_li) =
      index_scan_col_li(table, &index.key_col_li, &self.pk_col_li)?;
    self.key_cnt = index.key_col_li.len();
    self.field_li = out_ty.iter().map(|ty| storage_field_type(*ty)).collect();
    self.out_ty = out_ty;
    let mut dag = DagPlan::index_scan(
      table.phys_table_id,
      i64::try_from(index.index_id.get())
        .map_err(|_| Error::Invalid("index identifier exceeds the wire width"))?,
      column_info_li,
      index.unique,
      primary_wire_li,
    );
    if self.reverse
      && let ExecNode::IndexScan { desc, .. } = &mut dag.root
    {
      *desc = true;
    }
    Ok(Some(dag))
  }

  /// Pulls one DAG page and returns the handles it carries.
  async fn pull_dag_page<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    table: &TableMeta,
    txn: &Rc<Mutex<SqlTxn<B>>>,
    start_ts: u64,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Vec<DagIndexRow>>> {
    if self.done {
      return Ok(None);
    }
    if self.plan.is_none() {
      let Some(plan) = self.dag_plan(table)? else {
        self.done = true;
        return Ok(None);
      };
      self.plan = Some(plan);
    }
    if self.stream.is_none() {
      let Some(copr) = self.copr.as_ref().map(Rc::clone) else {
        self.done = true;
        return Ok(None);
      };
      let Some(plan) = self.plan.as_ref() else {
        self.done = true;
        return Ok(None);
      };
      // Record the table predicate epoch once when the stream opens. The
      // index side can return no row at all, so a serializable scan that only
      // waits for handles would never track the epoch it read.
      {
        let mut txn = ctx.race(txn.lock()).await?;
        ctx
          .race(txn.track_epoch(table.phys_table_id, table.scope_id))
          .await?
          .map_err(Error::from)?;
      }
      let page_size = u64::try_from(self.page_size.max(1)).unwrap_or(u64::MAX);
      let run = CoprRun {
        plan,
        begin: &self.start,
        end: &self.stop,
        start_ts,
        opt: CoprOpt {
          paging_size: page_size,
          read_mode: ReadMode::Leader,
          ..CoprOpt::new()
        },
        out_field_li: self.field_li.clone(),
        budget: ctx.budget,
        now: Instant::now(),
      };
      self.stream = Some(copr.open_stream(run));
    }
    let Some(stream) = self.stream.as_mut() else {
      self.done = true;
      return Ok(None);
    };
    let page = ctx
      .race(stream.next_page(ctx.budget, Instant::now()))
      .await?
      .map_err(Error::from)?;
    let Some(batch) = page else {
      self.stream = None;
      self.done = true;
      return Ok(None);
    };
    ctx.usage.record_rpc(batch.usage, Some("external"));
    if batch.region_cnt == 0 && batch.row_cnt() == 0 {
      return Ok(Some(Vec::new()));
    }
    let mut row_li = Vec::with_capacity(batch.row_cnt());
    for row in batch.row_li_iter() {
      let Some(handle) = self.row_handle(&row)? else {
        continue;
      };
      let key = if self.needs_dag_key() {
        Some(self.row_index_key(&row, &handle)?)
      } else {
        None
      };
      row_li.push((key, handle));
    }
    Ok(Some(row_li))
  }

  /// Rebuilds the storage handle of one DAG index row.
  fn row_handle(&self, row: &CoprRowRef) -> Result<Option<Handle>> {
    if self.key_cnt == 0 || row.col_li.len() < self.key_cnt {
      return Ok(None);
    }
    let handle_ty_li = &self.out_ty[self.key_cnt..];
    let handle_val_li = &row.col_li[self.key_cnt..];
    let mut value_li = Vec::with_capacity(handle_ty_li.len());
    for (value, ty) in handle_val_li.iter().zip(handle_ty_li) {
      value_li.push(copr_value(value, *ty)?);
    }
    Ok(typed_handle(handle_ty_li, &value_li))
  }
}

/// Two-stage index lookup: sorted handles feed a bounded `batch_get`.
///
/// The index side can either receive an already materialized handle list or
/// stream key-only index pages itself. Streamed pages ramp their size, dedupe
/// handles in a bounded window and yield one bounded table batch per pull, so a
/// large index never materializes every handle before the first row appears.
pub struct IndexLookUpExec<B: KvClient = TiKvClient> {
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  handle_li: Vec<Handle>,
  projection: Vec<ColId>,
  out_ty: Vec<SqlType>,
  residual: Option<Predicate>,
  batch_size: usize,
  limit: Option<u32>,
  emitted: usize,
  cursor: usize,
  index: Option<Box<IndexSide<B>>>,
  pending: Vec<Handle>,
}

impl<B: KvClient> IndexLookUpExec<B> {
  /// Creates the two-stage executor over a materialized handle list.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    handle_li: Vec<Handle>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      store: Box::new(store),
      txn,
      handle_li,
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: None,
      pending: Vec::new(),
    }
  }

  /// Creates the two-stage executor driven by a streaming index scan.
  pub fn from_index(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    index: IndexMeta,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Result<Self> {
    let meta = store.meta();
    let slot_col_li = store.full_projection();
    let magic = EXPR_MAGIC.to_le_bytes();
    let is_binary = |raw: &[u8]| raw.starts_with(&magic);
    // A SQL-text predicate or expression is enforced by the DML arbiter path,
    // not by this compiled-index scan. Passing `None` to `IndexSpec::from_meta`
    // would silently drop it and surface an opaque `InvalidSpec`; reject the
    // access path explicitly instead.
    if index
      .pred_raw
      .as_deref()
      .is_some_and(|raw| !is_binary(raw))
      || index
        .expr_raw
        .as_deref()
        .is_some_and(|raw| !is_binary(raw))
    {
      return Err(Error::Unsupported(
        "SQL-text index expression or predicate is not supported by IndexLookupExec",
      ));
    }
    let pred = index
      .pred_raw
      .as_deref()
      .map(|raw| compile_expr(raw, slot_col_li.clone()))
      .transpose()?;
    let expr = index
      .expr_raw
      .as_deref()
      .map(|raw| compile_expr(raw, slot_col_li))
      .transpose()?;
    let spec = IndexSpec::from_meta(
      meta.tenant_id,
      meta.phys_table_id,
      meta.scope_id,
      &index,
      pred,
      expr,
    )?
    .with_handle_kind(meta.handle_kind());
    let (start, stop) = key_range_pair(&store.index_range(&index)?);
    let pk_col_li = pk_col_li(meta).map_or_else(|| vec![store.handle_col()], <[ColId]>::to_vec);
    let side = IndexSide {
      spec,
      meta: index.clone(),
      pk_col_li,
      origin_start: start.clone(),
      origin_stop: stop.clone(),
      start,
      stop,
      reverse: false,
      dedupe: !index.unique,
      seen: BoundedDedupe::new(INDEX_DEDUPE_CAP),
      page_size: 64,
      max_page_size: 1024,
      done: false,
      copr: None,
      plan: None,
      stream: None,
      field_li: Vec::new(),
      out_ty: Vec::new(),
      key_cnt: 0,
      local_ready: false,
      local_add_li: Vec::new(),
      local_del_li: HashSet::default(),
      local_pos: 0,
      dag_buf: VecDeque::new(),
      dag_done: false,
    };
    Ok(Self {
      store: Box::new(store),
      txn,
      handle_li: Vec::new(),
      projection,
      out_ty,
      residual: None,
      batch_size: 256,
      limit: None,
      emitted: 0,
      cursor: 0,
      index: Some(Box::new(side)),
      pending: Vec::new(),
    })
  }

  /// Routes the index side through a TiKV `IndexScan` DAG.
  ///
  /// The local index scan is kept as the default because it works without a
  /// coprocessor client (embedded and transactional callers); a caller with a
  /// shared client opts into the pushed form here.
  pub fn with_copr(mut self, copr: Rc<CoprClient<B>>) -> Self {
    if let Some(index) = &mut self.index
      && index_supports_copr(self.store.meta(), &index.meta)
    {
      index.copr = Some(copr);
    }
    self
  }

  /// Compiled index-scan DAG, or `None` while the local path is used.
  pub fn dag_plan(&mut self) -> Result<Option<DagPlan>> {
    let table = self.store.meta().clone();
    match self.index.as_mut() {
      Some(index) => index.dag_plan(&table),
      None => Ok(None),
    }
  }

  /// Restricts the streaming index scan to `[start, stop)` within its prefix.
  pub fn with_range(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    if let Some(index) = &mut self.index {
      index.start = index.start.clone().max(start);
      if !stop.is_empty() && (index.stop.is_empty() || stop < index.stop) {
        index.stop = stop;
      }
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
      }
      index.stream = None;
      index.plan = None;
      // The narrowed range is the scan the caller asked for, so a later
      // reset re-streams it instead of the pre-narrowing prefix.
      index.origin_start = index.start.clone();
      index.origin_stop = index.stop.clone();
    }
    self
  }

  /// Scans the secondary index in descending key order when `reverse` is true.
  pub fn with_reverse(mut self, reverse: bool) -> Self {
    if let Some(index) = &mut self.index {
      index.reverse = reverse;
      index.stream = None;
      index.plan = None;
    }
    self
  }

  /// Caps total emitted rows for pushed `LIMIT` queries; zero emits nothing.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Attaches a residual predicate.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Sets the lookup batch size.
  pub const fn with_batch_size(mut self, batch_size: usize) -> Self {
    self.batch_size = batch_size;
    self
  }

  /// Sets the initial and maximum index page sizes.
  pub fn with_index_page(mut self, page_size: usize, max_page_size: usize) -> Self {
    if let Some(index) = &mut self.index {
      index.page_size = page_size.max(1);
      index.max_page_size = max_page_size.max(index.page_size);
    }
    self
  }

  /// Restarts the handle cursor and the streaming index side.
  ///
  /// The compiled index side survives: a correlated or `LATERAL` re-execution
  /// resets the operator per outer row and must stream its range again, so
  /// only the pagination range, the exhausted stream and the streamed dedupe
  /// window restart.
  pub fn reset(&mut self) {
    self.emitted = 0;
    self.cursor = 0;
    self.pending.clear();
    if let Some(index) = &mut self.index {
      index.start = index.origin_start.clone();
      index.stop = index.origin_stop.clone();
      index.done = false;
      index.stream = None;
      index.seen = BoundedDedupe::new(INDEX_DEDUPE_CAP);
      index.reset_local();
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      if let Some(limit) = self.limit
        && self.emitted >= limit as usize
      {
        return Ok(None);
      }
      self.fill_pending(ctx).await?;
      if self.pending.is_empty() {
        return Ok(None);
      }
      let mut take = self.pending.len().min(self.batch_size.max(1));
      if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        take = take.min((limit as usize).saturating_sub(self.emitted));
      }
      let handle_li: Vec<Handle> = self.pending.drain(..take).collect();
      let meta = self.store.meta();
      let value_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::from)?;
        ctx
          .race(
            self
              .store
              .batch_get_projected_row_li(&mut txn, &handle_li, &self.projection),
          )
          .await?
          .map_err(Error::from)?
      };
      let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), value_li.len());
      let mut row_cnt = 0usize;
      for row in value_li.into_iter().flatten() {
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        chunk.push_owned_li(&row)?;
        row_cnt = row_cnt.saturating_add(1);
        if let Some(limit) = self.limit
          && self.emitted.saturating_add(row_cnt) >= limit as usize
        {
          break;
        }
      }
      if row_cnt == 0 {
        continue;
      }
      self.emitted = self.emitted.saturating_add(row_cnt);
      return Ok(Some(chunk));
    }
  }

  /// Refills the pending handle buffer, either from the preloaded list or from
  /// the streaming index side.
  async fn fill_pending<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if self.index.is_none() {
      if self.pending.is_empty() && self.cursor < self.handle_li.len() {
        let end = (self.cursor + self.batch_size.max(1)).min(self.handle_li.len());
        self
          .pending
          .extend_from_slice(&self.handle_li[self.cursor..end]);
        self.cursor = end;
      }
      return Ok(());
    }
    if !self.pending.is_empty() {
      return Ok(());
    }
    if self.index.as_ref().is_some_and(|index| !index.local_ready) {
      let txn = ctx.race(self.txn.lock()).await?;
      if let Some(index) = self.index.as_mut() {
        index.prepare_local(&txn)?;
      }
    }
    if self.index.as_ref().is_some_and(|index| index.can_use_dag()) {
      return self.fill_pending_dag(ctx).await;
    }
    let Some(index) = &mut self.index else {
      return Ok(());
    };
    while self.pending.is_empty() && !index.done {
      ctx.checkpoint().await?;
      if !index.stop.is_empty() && index.start >= index.stop {
        index.done = true;
        break;
      }
      let page_size = if self.residual.is_none()
        && let Some(limit) = self.limit
      {
        index
          .page_size
          .min((limit as usize).saturating_sub(self.emitted).max(1))
      } else {
        index.page_size
      };
      let meta = self.store.meta();
      let pair_li = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(txn.track_epoch(meta.phys_table_id, meta.scope_id))
          .await?
          .map_err(Error::from)?;
        let lim = u32::try_from(page_size).unwrap_or(u32::MAX);
        if index.reverse {
          ctx
            .race(txn.scan_reverse(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::from)?
        } else {
          ctx
            .race(txn.scan(&index.start, &index.stop, lim))
            .await?
            .map_err(Error::from)?
        }
      };
      let Some((last_key, _)) = pair_li.last() else {
        index.done = true;
        break;
      };
      let last_key = last_key.clone();
      for (key, value) in pair_li {
        let entry = IndexEntry { key, value };
        let decoded = index.spec.decode(&entry)?;
        let handle = decoded.handle;
        if !index.dedupe || index.seen.insert(handle.encode_handle()) {
          self.pending.push(handle);
        }
      }
      if index.reverse {
        if last_key <= index.start || (!index.stop.is_empty() && last_key >= index.stop) {
          index.done = true;
        } else {
          index.stop = last_key;
        }
      } else {
        let mut next = last_key;
        next.push(0);
        if next <= index.start || (!index.stop.is_empty() && next >= index.stop) {
          index.done = true;
        } else {
          index.start = next;
        }
      }
      index.page_size = (index.page_size.saturating_mul(2)).min(index.max_page_size);
    }
    Ok(())
  }

  /// Refills the pending handles from the pushed `IndexScan` DAG.
  async fn fill_pending_dag<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if !self.pending.is_empty() {
      return Ok(());
    }
    let start_ts = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn.stmt_read_ts()
    };
    let txn = Rc::clone(&self.txn);
    let table = self.store.meta().clone();
    let Some(index) = self.index.as_mut() else {
      return Ok(());
    };
    let target = index.page_size.max(1);
    while self.pending.len() < target {
      ctx.checkpoint().await?;
      if index.dag_buf.is_empty() && !index.dag_done {
        match index.pull_dag_page(&table, &txn, start_ts, ctx).await? {
          Some(row_li) if row_li.is_empty() => index.dag_done = true,
          Some(row_li) => index.dag_buf.extend(row_li),
          None => index.dag_done = true,
        }
      }
      let (take_local, same_key) = {
        match (
          index.local_add_li.get(index.local_pos),
          index.dag_buf.front().and_then(|(key, _)| key.as_deref()),
        ) {
          (Some((local_key, _)), Some(dag_key)) => {
            let local_key = local_key.as_slice();
            let ordered = if index.reverse {
              local_key >= dag_key
            } else {
              local_key <= dag_key
            };
            (ordered, local_key == dag_key)
          }
          (Some(_), None) => (index.dag_buf.is_empty() && index.dag_done, false),
          (None, _) => (false, false),
        }
      };
      if take_local {
        if same_key {
          index.dag_buf.pop_front();
        }
        let Some((_, handle)) = index.local_add_li.get(index.local_pos) else {
          break;
        };
        let handle = handle.clone();
        index.local_pos = index.local_pos.saturating_add(1);
        if !index.dedupe || index.seen.insert(handle.encode_handle()) {
          self.pending.push(handle);
        }
        continue;
      }
      let Some((key, handle)) = index.dag_buf.pop_front() else {
        if index.dag_done {
          break;
        }
        continue;
      };
      if key.is_some_and(|key| index.local_del_li.contains(&key)) {
        continue;
      }
      if !index.dedupe || index.seen.insert(handle.encode_handle()) {
        self.pending.push(handle);
      }
    }
    Ok(())
  }
}
