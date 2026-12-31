/// Maximum source rows locked in one batched `get_for_update` round.
pub(crate) const DML_LOCK_BATCH_ROW_CNT: usize = DEFAULT_CHUNK_ROW_CNT;

/// Buffered input chunks drained one row at a time by a DML statement.
pub(crate) struct DmlSourceState {
  /// Input chunk currently being drained.
  chunk: Option<DataChunk>,
  /// Next row of `chunk`.
  row_cursor: usize,
}

impl DmlSourceState {
  /// Creates an empty source state before the first pull.
  pub(crate) fn new() -> Self {
    Self {
      chunk: None,
      row_cursor: 0,
    }
  }

  /// Drops buffered input and restarts the cursor.
  pub(crate) fn reset(&mut self) {
    self.chunk = None;
    self.row_cursor = 0;
  }

  /// Pulls the next source row without materializing the whole input.
  pub(crate) async fn next_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    input: &mut PhysExec<B>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    loop {
      if let Some(chunk) = self.chunk.as_ref() {
        let row_cnt = chunk.row_len();
        if self.row_cursor < row_cnt {
          ctx.tick(self.row_cursor)?;
          let row = chunk
            .row(self.row_cursor)
            .ok_or(Error::Invalid("dml source row is missing"))?;
          self.row_cursor = self.row_cursor.saturating_add(1);
          if self.row_cursor >= row_cnt {
            self.chunk = None;
            self.row_cursor = 0;
          }
          return Ok(Some(row));
        }
      }
      self.chunk = None;
      self.row_cursor = 0;
      let Some(chunk) = next_boxed(input, ctx).await? else {
        return Ok(None);
      };
      ctx.checkpoint().await?;
      if !chunk.is_empty() {
        self.chunk = Some(chunk);
      }
    }
  }
}

struct DmlRowImage {
  row: FreshRow,
  locked: bool,
}

/// A recursive action may have changed an already fetched row. Only a local
/// write or a candidate originally read without a lock needs another read.
async fn after_cascade<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  txn: &SqlTxnHandle<B>,
  store: &TableStore,
  key: &[u8],
  full: &[ColId],
  fresh: DmlRowImage,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<FreshRow>> {
  ctx.checkpoint().await?;
  let mut txn = txn.lease().map_err(Error::from)?;
  let raw = match txn.local_key_state(key) {
    LocalKeyState::Deleted => return Ok(None),
    LocalKeyState::Occupied => ctx.race(txn.get(key)).await?,
    LocalKeyState::Unwritten if fresh.locked => return Ok(Some(fresh.row)),
    LocalKeyState::Unwritten => {
      ctx
        .race(txn.get_for_update_row(key, LockStrength::Update, LockWait::Block))
        .await?
    }
  }
  .map_err(Error::from)?;
  let aad = RowKeyAad::new(txn.keyspace_id(), key);
  raw
    .map(|raw| fresh_from_raw(store, raw, full, aad))
    .transpose()
}

/// One source row located and locked before it is modified.
pub(crate) struct LockedDmlRow {
  /// Source row carried by the input scan.
  pub old_row: DataRow,
  /// Routed child that owns the row, or `None` for the statement target.
  pub target: Option<PartitionTarget>,
  /// Remapped primary-key columns of `target`, when routed.
  pub routed_pk: Option<Vec<ColId>>,
  /// Handle the row occupied before the write.
  pub handle: Handle,
  /// Row image and whether the batch took a write lock before reading it.
  fresh: DmlRowImage,
}

/// One source row before its target key is locked.
struct DmlLockCandidate {
  old_row: DataRow,
  target: Option<PartitionTarget>,
  routed_pk: Option<Vec<ColId>>,
  handle: Handle,
  key: Vec<u8>,
}

/// Locates the physical store and handle of one scanned source row.
fn prepare_dml_candidate<B: KvStore, H: DmlHostSpi<B>>(
  host: &H,
  event: DmlEvent,
  store: &TableStore,
  projection: &[ColId],
  pk_col_li: &[ColId],
  old_row: DataRow,
) -> Result<DmlLockCandidate> {
  let scanned = old_row.get(..projection.len()).ok_or(Error::RowWidth)?;
  let scan_view = (store, projection);
  if let Some(target) = host.route_partition(event, scanned, scan_view)? {
    let routed_pk = remap_pk_col_li(projection, &target.projection, pk_col_li);
    let handle = row_handle_of(&target.store, &target.projection, &old_row, &routed_pk)?;
    let key = target.store.row_key(&handle);
    return Ok(DmlLockCandidate {
      old_row,
      target: Some(target),
      routed_pk: Some(routed_pk),
      handle,
      key,
    });
  }
  let handle = row_handle_of(store, projection, &old_row, pk_col_li)?;
  let key = store.row_key(&handle);
  Ok(DmlLockCandidate {
    old_row,
    target: None,
    routed_pk: None,
    handle,
    key,
  })
}

/// Locks one batch of row keys and returns their latest committed payloads.
async fn lock_dml_key_li<D, P, B>(
  txn: &SqlTxnHandle<B>,
  key_li: &[Vec<u8>],
  fence_li: &[SchemaFence],
  require_lock: bool,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<(Vec<Option<Vec<u8>>>, bool)>
where
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvStore,
{
  if key_li.is_empty() {
    return Ok((Vec::new(), false));
  }
  ctx.checkpoint().await?;
  let mut guard = txn.lease().map_err(Error::from)?;
  for fence in fence_li {
    guard.set_schema_fence(*fence);
  }
  let locked = require_lock || !guard.can_pipeline();
  let raw_li = if !locked {
    ctx
      .race(guard.batch_get(key_li))
      .await?
      .map_err(Error::from)?
  } else {
    ctx
      .race(guard.batch_get_for_update_row_li(key_li, LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::from)?
  };
  Ok((raw_li, locked))
}

/// Static target and filtering inputs of one batched write-lock round.
pub(crate) struct DmlLockBatchReq<'a> {
  /// DML event routed through the host.
  pub event: DmlEvent,
  /// Statement target store.
  pub store: &'a TableStore,
  /// Projected target columns.
  pub projection: &'a [ColId],
  /// Primary-key columns in key order.
  pub pk_col_li: &'a [ColId],
  /// Destination keys this statement already produced.
  pub skip_key: Option<&'a HashSet<Vec<u8>>>,
}

/// Locks a bounded batch of source rows and decodes their latest row images.
///
/// Rows routed to a child partition lock their child key first; a child that
/// no longer owns a key falls back to the statement target in a second batch,
/// matching the per-row lookup it replaces. `skip_key` filters destination keys
/// this statement already produced so a later scan page never revisits a moved
/// row.
pub(crate) async fn lock_dml_batch<D, P, B, H>(
  host: &H,
  req: DmlLockBatchReq<'_>,
  row_li: Vec<DataRow>,
  txn: &SqlTxnHandle<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Vec<LockedDmlRow>>
where
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvStore,
  H: DmlHostSpi<B>,
{
  let DmlLockBatchReq {
    event,
    store,
    projection,
    pk_col_li,
    skip_key,
  } = req;
  let mut candidate_li = Vec::with_capacity(row_li.len());
  for old_row in row_li {
    let candidate = prepare_dml_candidate(host, event, store, projection, pk_col_li, old_row)?;
    if skip_key.is_some_and(|skip| skip.contains(candidate.key.as_slice())) {
      continue;
    }
    candidate_li.push(candidate);
  }
  if candidate_li.is_empty() {
    return Ok(Vec::new());
  }
  let key_li: Vec<Vec<u8>> = candidate_li
    .iter_mut()
    .map(|item| take(&mut item.key))
    .collect();
  let fence_li: Vec<SchemaFence> = candidate_li
    .iter()
    .filter_map(|item| item.target.as_ref().map(|target| target.fence))
    .collect();
  ctx.checkpoint().await?;
  let keyspace_id = txn.lease().map_err(Error::from)?.keyspace_id();
  // Cascades discover children at the statement snapshot. An optimistic
  // batch_get would recheck the old key against that same stale image.
  let require_lock = host.cascade_mutated_table(store.meta().phys_table_id)
    || (!fence_li.is_empty()
      && candidate_li.iter().any(|candidate| {
        candidate
          .target
          .as_ref()
          .is_some_and(|target| host.cascade_mutated_table(target.store.meta().phys_table_id))
      }));
  let (raw_li, locked) = lock_dml_key_li(txn, &key_li, &fence_li, require_lock, ctx).await?;
  let default_full = store.full_projection();
  let mut pending_li: Vec<(DmlLockCandidate, Option<DmlRowImage>)> =
    Vec::with_capacity(candidate_li.len());
  for ((candidate, key), raw) in candidate_li.into_iter().zip(&key_li).zip(raw_li) {
    let fresh = raw
      .map(|raw| {
        let aad = RowKeyAad::new(keyspace_id, key);
        match &candidate.target {
          Some(target) => fresh_from_raw(&target.store, raw, &target.store.full_projection(), aad),
          None => fresh_from_raw(store, raw, &default_full, aad),
        }
      })
      .transpose()?;
    pending_li.push((candidate, fresh.map(|row| DmlRowImage { row, locked })));
  }
  let fallback_idx_li: Vec<usize> = pending_li
    .iter()
    .enumerate()
    .filter(|(_, (candidate, fresh))| candidate.target.is_some() && fresh.is_none())
    .map(|(index, _)| index)
    .collect();
  if !fallback_idx_li.is_empty() {
    let mut handle_li = Vec::with_capacity(fallback_idx_li.len());
    let mut key_li = Vec::with_capacity(fallback_idx_li.len());
    for &index in &fallback_idx_li {
      let (candidate, _) = &pending_li[index];
      let handle = row_handle_of(store, projection, &candidate.old_row, pk_col_li)?;
      key_li.push(store.row_key(&handle));
      handle_li.push(handle);
    }
    let (raw_li, locked) = lock_dml_key_li(txn, &key_li, &[], require_lock, ctx).await?;
    for (((&index, handle), key), raw) in fallback_idx_li
      .iter()
      .zip(handle_li)
      .zip(&key_li)
      .zip(raw_li)
    {
      let (candidate, fresh_slot) = &mut pending_li[index];
      candidate.target = None;
      candidate.routed_pk = None;
      candidate.handle = handle;
      *fresh_slot = raw
        .map(|raw| fresh_from_raw(store, raw, &default_full, RowKeyAad::new(keyspace_id, key)))
        .transpose()?
        .map(|row| DmlRowImage { row, locked });
    }
  }
  let mut out = Vec::with_capacity(pending_li.len());
  for (candidate, fresh) in pending_li {
    let Some(fresh) = fresh else {
      continue;
    };
    out.push(LockedDmlRow {
      old_row: candidate.old_row,
      target: candidate.target,
      routed_pk: candidate.routed_pk,
      handle: candidate.handle,
      fresh,
    });
  }
  Ok(out)
}

/// Static target of one row replacement.
struct ReplaceSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  /// Primary-key columns in key order.
  pk_col_li: &'a [ColId],
  /// Unique indexes maintained for the target.
  probe_li: &'a [UniqueProbe],
}

/// Replaces one row, moving it when the assignments changed the handle.
///
/// `fresh` is the latest committed payload read under the write lock, decoded
/// against the full table projection. The replacement merges the assigned
/// columns over that payload, so a projection narrower than the table never
/// falls back to the catalog default for an untouched column. Returns the
/// stored handle, or `None` when the row no longer exists.
async fn replace_row<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  spec: &ReplaceSpec<'_>,
  txn: &mut SqlTxn<B>,
  old_handle: &Handle,
  new_row: &[OwnedDatum],
  fresh: &FreshRow,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<Handle>> {
  let full = spec.store.full_projection();
  let (value_li, probe_row) = if spec.projection == full.as_slice() {
    (value_li_of(spec.projection, new_row), new_row.to_vec())
  } else {
    let mut merged = fresh.value_li.clone();
    for (col, value) in spec.projection.iter().zip(new_row) {
      if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
        slot.1 = value.clone();
      }
    }
    let row = merged.iter().map(|(_, value)| value.clone()).collect();
    (merged, row)
  };
  // A secondary unique key may collide even when the primary key did not
  // change, so both paths probe every maintained unique index once. The probe
  // keys are locked unless the transaction is optimistic and lock-free.
  if let Some((conflict, _)) = unique_conflict(
    spec.store,
    txn,
    ConflictProbe {
      probe_li: spec.probe_li,
      own_handle: Some(old_handle),
      row: (&probe_row, &full),
      locked: false,
      prefetch: None,
      arbiter: ArbiterFilter::All,
    },
    ctx,
  )
  .await?
    && &conflict != old_handle
  {
    return Err(Error::DuplicateKey);
  }
  let new_handle = if spec.pk_col_li.is_empty() {
    // A table without a primary key keeps its synthetic storage handle.
    old_handle.clone()
  } else {
    handle_of_row(spec.store, spec.projection, new_row, spec.pk_col_li)?
  };
  if &new_handle == old_handle {
    let updated = ctx
      .race(
        spec
          .store
          .update_with_old(txn, old_handle, &value_li, Some(&fresh.raw)),
      )
      .await?
      .map_err(Error::from)?;
    return Ok(updated.then(|| old_handle.clone()));
  }
  if !txn.can_pipeline() {
    let key = spec.store.row_key(&new_handle);
    ctx
      .race(txn.lock_key_li(from_ref(&key), LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::from)?;
  }
  if fresh_row(spec.store, txn, &new_handle, &full, ctx)
    .await?
    .is_some()
  {
    return Err(Error::DuplicateKey);
  }
  let deleted = ctx
    .race(
      spec
        .store
        .delete_with_old(txn, old_handle, Some(&fresh.raw)),
    )
    .await?
    .map_err(Error::from)?;
  if !deleted {
    return Ok(None);
  }
  ensure_txn_xid(txn).await?;
  spec
    .store
    .insert(txn, &new_handle, &value_li)
    .map_err(Error::from)?;
  Ok(Some(new_handle))
}
