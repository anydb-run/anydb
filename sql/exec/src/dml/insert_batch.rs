use core::mem::replace;

use ihash::{Entry, HashMapExt, hash64};
use smallvec::SmallVec;

/// Maximum rows combined into one cross-row unique-probe batch.
const INSERT_PROBE_BATCH_ROW_CAP: usize = 128;

/// Maximum encoded probe-key bytes combined into one cross-row probe batch.
const INSERT_PROBE_BATCH_BYTE_CAP: usize = 256 * 1024;

/// Inline slot capacity for unique-index probe indices of a single row.
const BATCH_PROBE_SLOT_INLINE: usize = 4;

/// Deduplicated probe keys and total encoded key bytes for one batch.
struct BatchKeyDedup {
  key_li: Vec<Vec<u8>>,
  bucket_by_hash: HashMap<u64, SmallVec<[usize; 2]>>,
  byte_cnt: usize,
}

impl BatchKeyDedup {
  fn new(row_cap: usize) -> Self {
    let cap = row_cap.saturating_mul(2);
    Self {
      key_li: Vec::with_capacity(cap),
      bucket_by_hash: HashMap::with_capacity(cap),
      byte_cnt: 0,
    }
  }

  fn find_slot(&self, key: &[u8]) -> Option<usize> {
    let digest = hash64(key);
    let bucket = self.bucket_by_hash.get(&digest)?;
    bucket.iter().copied().find(|&slot| {
      self
        .key_li
        .get(slot)
        .is_some_and(|existing| existing.as_slice() == key)
    })
  }

  fn insert_key(&mut self, key: Vec<u8>) -> usize {
    let digest = hash64(&key);
    if let Some(bucket) = self.bucket_by_hash.get(&digest)
      && let Some(slot) = bucket.iter().copied().find(|&slot| {
        self
          .key_li
          .get(slot)
          .is_some_and(|existing| existing.as_slice() == key.as_slice())
      })
    {
      return slot;
    }
    let slot = self.key_li.len();
    self.byte_cnt = self.byte_cnt.saturating_add(key.len());
    self.key_li.push(key);
    self.bucket_by_hash.entry(digest).or_default().push(slot);
    slot
  }
}

/// Compiled unique-probe metadata cached per target child partition in one batch.
struct ChildBatchMeta {
  child_full: Vec<ColId>,
  probe_li: Vec<UniqueProbe>,
  pk_col_li: Vec<ColId>,
}

/// Cache key for compiled unique-probe metadata of a child partition.
type ChildMetaKey = i64;

/// Per-batch cache of compiled child-partition unique-probe metadata.
type ChildMetaMap = HashMap<ChildMetaKey, ChildBatchMeta>;

/// Prepared row waiting to be validated and written after the batch probe.
struct PreparedBatchRow {
  full_row: DataRow,
  routed: Option<Box<PartitionTarget>>,
  handle: Option<Handle>,
  pk_slot: Option<usize>,
  probe_slot_li: SmallVec<[Option<usize>; BATCH_PROBE_SLOT_INLINE]>,
}

/// Candidate row before checking the batch byte limit.
struct CandidateBatchRow {
  full_row: DataRow,
  routed: Option<Box<PartitionTarget>>,
  handle: Option<Handle>,
  pk_key: Option<Vec<u8>>,
  probe_key_li: Vec<Option<Vec<u8>>>,
}

enum BatchPrepOutcome {
  Row(Box<CandidateBatchRow>),
  Skip,
}

struct BatchPrepState {
  dedup: BatchKeyDedup,
  child_meta_map: ChildMetaMap,
  row_li: Vec<PreparedBatchRow>,
}

impl BatchPrepState {
  fn new(row_cap: usize) -> Self {
    Self {
      dedup: BatchKeyDedup::new(row_cap),
      child_meta_map: HashMap::default(),
      row_li: Vec::with_capacity(row_cap),
    }
  }

  fn added_byte_cnt(&self, candidate: &CandidateBatchRow) -> usize {
    let mut added = 0_usize;
    if let Some(key) = &candidate.pk_key
      && self.dedup.find_slot(key).is_none()
    {
      added = added.saturating_add(key.len());
    }
    for key_opt in &candidate.probe_key_li {
      if let Some(key) = key_opt
        && self.dedup.find_slot(key).is_none()
      {
        added = added.saturating_add(key.len());
      }
    }
    added
  }

  fn push_candidate(&mut self, candidate: CandidateBatchRow) {
    let pk_slot = candidate.pk_key.map(|key| self.dedup.insert_key(key));
    let mut probe_slot_li = SmallVec::with_capacity(candidate.probe_key_li.len());
    for key_opt in candidate.probe_key_li {
      probe_slot_li.push(key_opt.map(|key| self.dedup.insert_key(key)));
    }
    self.row_li.push(PreparedBatchRow {
      full_row: candidate.full_row,
      routed: candidate.routed,
      handle: candidate.handle,
      pk_slot,
      probe_slot_li,
    });
  }
}

/// Deferred `ON CONFLICT` row preparation inputs.
struct DelayedRowReq<'a> {
  value_li: &'a mut Vec<(ColId, OwnedDatum)>,
  full_row: DataRow,
  eager_default_li: &'a [DefaultNextvalSlot],
  deferred_default_li: &'a [DefaultNextvalSlot],
  auto_defer: bool,
}

/// Prepared row produced by the deferred `ON CONFLICT` path.
struct DelayedRowPrep {
  full_row: DataRow,
  routed: Option<PartitionTarget>,
  conflict: Option<(Handle, FreshRow)>,
  allocated: Option<i64>,
}

impl<B: KvStore> InsertExec<B> {
  /// Probes the arbiter before consuming deferred identity or `nextval` defaults.
  #[inline(never)]
  async fn prepare_delayed_row<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<D, P, B>,
    req: DelayedRowReq<'_>,
  ) -> Result<Option<DelayedRowPrep>> {
    let DelayedRowReq {
      value_li,
      mut full_row,
      eager_default_li,
      deferred_default_li,
      auto_defer,
    } = req;
    let mut allocated = None;
    if !auto_defer && self.auto_id.is_some() {
      allocated = cold_stack(self.allocate_auto_id(value_li, &mut full_row, ctx)).await?;
    }
    if !eager_default_li.is_empty() {
      cold_stack(eval_default_nextval_li(
        eager_default_li,
        &mut full_row,
        host,
        self.store.as_ref(),
      ))
      .await?;
    }
    let mut routed = host.route_partition(
      DmlEvent::Insert,
      &full_row,
      (self.store.as_ref(), self.cfg.table_col_li.as_slice()),
    )?;
    let mut conflict =
      cold_stack(self.find_conflict(host, &full_row, routed.as_ref(), true, ctx)).await?;
    if conflict.is_none() {
      if auto_defer && self.auto_id.is_some() {
        allocated = cold_stack(self.allocate_auto_id(value_li, &mut full_row, ctx)).await?;
      }
      if !deferred_default_li.is_empty() {
        cold_stack(eval_default_nextval_li(
          deferred_default_li,
          &mut full_row,
          host,
          self.store.as_ref(),
        ))
        .await?;
      }
      let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
      if matches!(
        cold_stack(host.before_row(DmlEvent::Insert, &mut full_row, None, view)).await?,
        BeforeOutcome::Skip
      ) {
        if let Some(id) = allocated
          && let Some(auto_id) = &self.auto_id
        {
          auto_id.cache.try_rollback_last(auto_id.key, id);
        }
        return Ok(None);
      }
      cold_stack(host.compute_generated_col_li(DmlEvent::Insert, &mut full_row, view)).await?;
      routed = host.route_partition(DmlEvent::Insert, &full_row, view)?;
      conflict =
        cold_stack(self.find_conflict(host, &full_row, routed.as_ref(), true, ctx)).await?;
    }
    Ok(Some(DelayedRowPrep {
      full_row,
      routed,
      conflict,
      allocated,
    }))
  }

  /// Whether any omitted column carries a textual default that may be volatile.
  fn has_text_default(&self) -> bool {
    self.col_source.iter().any(|source| {
      matches!(
        source,
        InsertColSource::Default(_, Some(OwnedDatum::Text(_)))
      )
    })
  }

  /// Prepares, probes, and applies one bounded multi-row batch in input order.
  ///
  /// Returns `Ok(false)` when the first row of the window cannot be batched so
  /// the caller falls through to the single-row path.
  #[inline(never)]
  async fn run_insert_batch<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
    out: &mut Vec<DataRow>,
  ) -> Result<bool> {
    let source_len = self.source_li.as_ref().map_or(0, Vec::len);
    let max_row = source_len
      .saturating_sub(self.source_cursor)
      .min(INSERT_PROBE_BATCH_ROW_CAP);
    let mut prep = BatchPrepState::new(max_row);
    let mut consumed_any = false;
    while prep.row_li.len() < INSERT_PROBE_BATCH_ROW_CAP && self.source_cursor < source_len {
      ctx.checkpoint().await?;
      let outcome =
        match cold_stack(self.prepare_one_batch_row(host, &mut prep.child_meta_map)).await {
          Ok(outcome) => outcome,
          Err(err) if prep.row_li.is_empty() => return Err(err),
          // Keep the failing row at `source_cursor` so earlier rows in the batch
          // validate and apply first, preserving exact input-order diagnostics.
          Err(_) => break,
        };
      match outcome {
        BatchPrepOutcome::Skip => {
          self.consume_source_row();
          consumed_any = true;
        }
        BatchPrepOutcome::Row(candidate) => {
          let added = prep.added_byte_cnt(&candidate);
          if !prep.row_li.is_empty()
            && prep.dedup.byte_cnt.saturating_add(added) > INSERT_PROBE_BATCH_BYTE_CAP
          {
            break;
          }
          prep.push_candidate(*candidate);
          self.consume_source_row();
          consumed_any = true;
        }
      }
    }
    if prep.row_li.is_empty() {
      return Ok(consumed_any);
    }
    let raw_li = {
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
      self
        .track_batch_predicate_epoch(host, &mut txn, &prep.row_li)
        .await?;
      self
        .probe_dedup_key_li(ctx, &mut txn, &prep.dedup.key_li)
        .await?
    };
    if host.fk_enabled() && !prep.row_li.is_empty() {
      let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
      let fk_row_li: Vec<&[OwnedDatum]> = prep
        .row_li
        .iter()
        .map(|row| row.full_row.as_slice())
        .collect();
      cold_stack(host.prefetch_fk_batch(DmlEvent::Insert, &fk_row_li, view)).await?;
    }
    let mut batch_written = vec![false; prep.dedup.key_li.len()];
    for row in &prep.row_li {
      ctx.checkpoint().await?;
      self
        .check_batch_row_conflict(ctx, row, &prep, &raw_li, &batch_written)
        .await?;
      cold_stack(self.apply_insert_row(
        host,
        ctx,
        ApplyInsertReq {
          full_row: &row.full_row,
          routed: row.routed.as_deref(),
          pre_handle: row.handle.as_ref(),
          allocated: None,
        },
        out,
      ))
      .await?;
      mark_batch_slot_written(&mut batch_written, row);
    }
    Ok(true)
  }

  /// Releases the current source row and advances `source_cursor`.
  fn consume_source_row(&mut self) {
    if let Some(source_li) = self.source_li.as_mut()
      && let Some(slot) = source_li.get_mut(self.source_cursor)
    {
      let _ = take(slot);
    }
    self.source_cursor = self.source_cursor.saturating_add(1);
  }

  /// Builds candidate keys for `source_li[source_cursor]` without mutating
  /// transaction or statement state.
  #[inline(never)]
  async fn prepare_one_batch_row<H: DmlHostSpi<B>>(
    &self,
    host: &mut H,
    child_meta_map: &mut ChildMetaMap,
  ) -> Result<BatchPrepOutcome> {
    let mut value_li = {
      let source_li = self
        .source_li
        .as_ref()
        .ok_or(Error::Invalid("insert source is missing"))?;
      let input_row = source_li
        .get(self.source_cursor)
        .ok_or(Error::Invalid("insert source cursor is out of bounds"))?;
      self.supplied_li(input_row)
    };
    for (col_id, value) in &mut value_li {
      *value = host.coerce_value(
        self.store.as_ref(),
        *col_id,
        replace(value, OwnedDatum::Null),
      )?;
    }
    let mut full_row = self.full_row(&value_li, host).await?;
    let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
    if matches!(
      cold_stack(host.before_row(DmlEvent::Insert, &mut full_row, None, view)).await?,
      BeforeOutcome::Skip
    ) {
      return Ok(BatchPrepOutcome::Skip);
    }
    cold_stack(host.compute_generated_col_li(DmlEvent::Insert, &mut full_row, view)).await?;
    let routed = host
      .route_partition(DmlEvent::Insert, &full_row, view)?
      .map(Box::new);
    let (handle, pk_key, probe_key_li) = match &routed {
      Some(target) => {
        let cache_key = target.store.meta().phys_table_id;
        let meta = match child_meta_map.entry(cache_key) {
          Entry::Occupied(entry) => entry.into_mut(),
          Entry::Vacant(entry) => {
            let child_full = target.store.full_projection();
            let probe_li = compile_probe_li(&target.store, &child_full)?;
            let pk_col_li = remap_pk_col_li(
              &self.cfg.table_col_li,
              &target.projection,
              &self.cfg.pk_col_li,
            );
            entry.insert(ChildBatchMeta {
              child_full,
              probe_li,
              pk_col_li,
            })
          }
        };
        let routed_row = project_into(
          &meta.child_full,
          &target.projection,
          &full_row,
          &target.store,
        );
        let handle = if meta.pk_col_li.is_empty() {
          None
        } else {
          Some(host.resolve_handle(
            &target.store,
            &meta.child_full,
            &routed_row,
            &meta.pk_col_li,
          )?)
        };
        let pk_key = handle.as_ref().map(|item| target.store.row_key(item));
        let probe_key_li = unique_probe_key_slot_li(&meta.probe_li, &meta.child_full, &routed_row)?;
        (handle, pk_key, probe_key_li)
      }
      None => {
        let handle = if self.cfg.pk_col_li.is_empty() {
          None
        } else {
          Some(host.resolve_handle(
            self.store.as_ref(),
            &self.cfg.table_col_li,
            &full_row,
            &self.cfg.pk_col_li,
          )?)
        };
        let pk_key = handle.as_ref().map(|item| self.store.row_key(item));
        let probe_key_li =
          unique_probe_key_slot_li(&self.probe_li, &self.cfg.table_col_li, &full_row)?;
        (handle, pk_key, probe_key_li)
      }
    };
    Ok(BatchPrepOutcome::Row(Box::new(CandidateBatchRow {
      full_row,
      routed,
      handle,
      pk_key,
      probe_key_li,
    })))
  }

  /// Fetches or locks all deduplicated candidate keys in one batched round.
  async fn probe_dedup_key_li<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    txn: &mut SqlTxn<B>,
    key_li: &[Vec<u8>],
  ) -> Result<Vec<Option<Vec<u8>>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    if txn.can_pipeline() {
      ctx.race(txn.batch_get(key_li)).await?.map_err(Error::from)
    } else {
      ctx
        .race(txn.batch_get_for_update(key_li, LockStrength::Update, LockWait::Block))
        .await?
        .map_err(Error::from)
    }
  }

  /// Tracks the partial-unique predicate epoch of every distinct write target.
  ///
  /// The single-row path tracks the epoch before any probe; batching must give
  /// each routed child store the same serializable read-set coverage.
  async fn track_batch_predicate_epoch<H: DmlHostSpi<B>>(
    &self,
    host: &mut H,
    txn: &mut SqlTxn<B>,
    row_li: &[PreparedBatchRow],
  ) -> Result<()> {
    let mut seen = HashSet::default();
    for row in row_li {
      let target = row.routed.as_deref();
      let store = target.map_or(self.store.as_ref(), |target| &target.store);
      let meta = store.meta();
      if !seen.insert(meta.phys_table_id) {
        continue;
      }
      if let Some(target) = target {
        txn.set_schema_fence(target.fence);
      }
      host.track_predicate_epoch(txn, store).await?;
    }
    Ok(())
  }

  /// Verifies primary-key and unique-index conflicts for one prepared row in
  /// constraint order, merging storage results with prior writes in this batch.
  async fn check_batch_row_conflict<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    row: &PreparedBatchRow,
    prep: &BatchPrepState,
    raw_li: &[Option<Vec<u8>>],
    batch_written: &[bool],
  ) -> Result<()> {
    if let Some(slot) = row.pk_slot {
      let hit_existing = raw_li.get(slot).and_then(Option::as_ref).is_some();
      let hit_batch = batch_written.get(slot).copied().unwrap_or(false);
      if hit_existing || hit_batch {
        return Err(Error::DuplicateKey);
      }
    }
    let (store, child_meta) = match &row.routed {
      Some(target) => {
        let key = target.store.meta().phys_table_id;
        (&target.store, prep.child_meta_map.get(&key))
      }
      None => (self.store.as_ref(), None),
    };
    let (probe_li, probe_proj): (&[UniqueProbe], &[ColId]) = match child_meta {
      Some(meta) => (meta.probe_li.as_slice(), meta.child_full.as_slice()),
      None => (self.probe_li.as_slice(), self.cfg.table_col_li.as_slice()),
    };
    for (probe, slot_opt) in probe_li.iter().zip(&row.probe_slot_li) {
      let Some(slot) = *slot_opt else {
        continue;
      };
      if batch_written.get(slot).copied().unwrap_or(false) {
        return Err(Error::DuplicateKey);
      }
      let Some(raw) = raw_li.get(slot).and_then(Option::as_ref) else {
        continue;
      };
      let key = prep
        .dedup
        .key_li
        .get(slot)
        .ok_or(Error::Invalid("batch probe key slot is out of bounds"))?;
      let decoded = probe.spec.decode(&IndexEntry {
        key: key.clone(),
        value: raw.clone(),
      })?;
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
      if let Some(target) = &row.routed {
        txn.set_schema_fence(target.fence);
      }
      if fresh_row(store, &mut txn, &decoded.handle, probe_proj, ctx)
        .await?
        .is_some()
      {
        return Err(Error::DuplicateKey);
      }
    }
    Ok(())
  }
}

/// Prepared payload of one conflict-free insert row ready for validation and write.
struct ApplyInsertReq<'a> {
  full_row: &'a DataRow,
  routed: Option<&'a PartitionTarget>,
  pre_handle: Option<&'a Handle>,
  allocated: Option<i64>,
}

impl<B: KvStore> InsertExec<B> {
  /// Validates, writes, maintains secondary indexes, fires row hooks, and
  /// evaluates `RETURNING` for one conflict-free row.
  #[inline(never)]
  async fn apply_insert_row<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    ctx: &mut ExecContext<D, P, B>,
    req: ApplyInsertReq<'_>,
    out: &mut Vec<DataRow>,
  ) -> Result<()> {
    let ApplyInsertReq {
      full_row,
      routed,
      pre_handle,
      allocated,
    } = req;
    if let Some(corr) = &mut self.correlated {
      cold_stack(corr.refresh(ctx, full_row)).await?;
    }
    let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
    if !cold_stack(host.validate_check_constraint_li(DmlEvent::Insert, full_row, view)).await? {
      return Err(Error::Invalid("check constraint violated"));
    }
    host.validate_row(&self.cfg.table_col_li, full_row)?;
    if let Some(check) = &self.check
      && !cold_stack(eval_pred_row(ctx, check, full_row)).await?
    {
      return Err(Error::PolicyViolation);
    }
    let (store, target_proj, target_pk) = match routed {
      Some(target) => (
        &target.store,
        target.projection.as_slice(),
        remap_pk_col_li(
          &self.cfg.table_col_li,
          &target.projection,
          &self.cfg.pk_col_li,
        ),
      ),
      None => (
        self.store.as_ref(),
        self.cfg.table_col_li.as_slice(),
        self.cfg.pk_col_li.clone(),
      ),
    };
    // A `BEFORE` rewrite, generated column or deferred default must reach the
    // store payload, and a routed child receives its own column ids.
    let value_li: Vec<(ColId, OwnedDatum)> = target_proj
      .iter()
      .copied()
      .zip(full_row.iter().cloned())
      .collect();
    if host.fk_enabled() {
      cold_stack(host.validate_fk(DmlEvent::Insert, None, full_row, view)).await?;
    }
    let handle = match pre_handle {
      Some(handle) => handle.clone(),
      None => host.resolve_handle(store, target_proj, full_row, &target_pk)?,
    };
    let inserted = {
      ctx.checkpoint().await?;
      let mut txn = self.txn.lease().map_err(Error::from)?;
      if let Some(target) = routed {
        txn.set_schema_fence(target.fence);
      }
      match ensure_txn_xid(&mut txn).await {
        Ok(_) => store
          .insert(&mut txn, &handle, &value_li)
          .map_err(Error::from),
        Err(err) => Err(err),
      }
    };
    if let Err(err) = inserted {
      if let Some(id) = allocated
        && let Some(auto_id) = &self.auto_id
      {
        auto_id.cache.try_rollback_last(auto_id.key, id);
      }
      return Err(err);
    }
    if self.conflict.is_some() {
      self.written.insert(store.row_key(&handle));
    }
    // Secondary indexes are maintained only after the storage write succeeds,
    // so a rejected insert never pollutes index state. A routed child observes
    // its physical full-projection order.
    let index_row;
    let hook_row: &[OwnedDatum] = if routed.is_some() {
      index_row = project_into(&store.full_projection(), target_proj, full_row, store);
      &index_row
    } else {
      full_row
    };
    cold_stack(host.maintain_custom_index(
      DmlEvent::Insert,
      IndexHandle::new(&handle),
      store,
      None,
      hook_row,
    ))
    .await?;
    cold_stack(host.capture_transition_row(DmlEvent::Insert, None, full_row, view)).await?;
    self.inserted_cnt = self.inserted_cnt.saturating_add(1);
    if self.first_inserted_auto.is_none() {
      self.first_inserted_auto = allocated;
    }
    cold_stack(host.after_row(DmlEvent::Insert, None, full_row, view)).await?;
    if self.returning.is_some() {
      // The inserted row is exactly `full_row`; re-reading it would add a
      // round trip without observing any other value.
      let old_row = vec![OwnedDatum::Null; full_row.len()];
      cold_stack(self.push_returning(
        out,
        &old_row,
        full_row,
        ReturningTail::new(
          BareSide::New,
          None,
          Some(ReturningSys {
            table_oid: store.meta().pg_oid,
            xmin: self.cur_xid,
            xmax: 0,
          }),
        ),
        ctx,
      ))
      .await?;
    }
    Ok(())
  }
}

/// Marks every key slot written by a committed-to-txn row inside the batch.
fn mark_batch_slot_written(batch_written: &mut [bool], row: &PreparedBatchRow) {
  if let Some(slot) = row.pk_slot
    && let Some(flag) = batch_written.get_mut(slot)
  {
    *flag = true;
  }
  for slot_opt in &row.probe_slot_li {
    if let Some(slot) = *slot_opt
      && let Some(flag) = batch_written.get_mut(slot)
    {
      *flag = true;
    }
  }
}
