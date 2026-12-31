/// `ON CONFLICT` action.
#[derive(Clone, Debug)]
pub enum ConflictActionSpec {
  /// `DO NOTHING`.
  Nothing,
  /// `DO UPDATE SET ... [WHERE ...]`.
  Update {
    /// Column and replacement expression.
    set_li: Vec<(usize, ScalarExpr)>,
    /// Conflict `WHERE`.
    where_clause: Option<Predicate>,
  },
  /// `DO SELECT [FOR ...] [WHERE ...]`.
  Select {
    /// Row lock strength.
    lock: Option<LockStrength>,
    /// Conflict `WHERE`.
    where_clause: Option<Predicate>,
  },
}

/// Bound conflict clause.
#[derive(Clone, Debug)]
pub struct ConflictSpec {
  /// Conflict action.
  pub action: ConflictActionSpec,
  /// Row-security filter over `existing || proposed`.
  pub using_filter: Option<Predicate>,
  /// Row-security `WITH CHECK` predicate over the replacement row.
  pub check: Option<Predicate>,
  /// Whether an update that leaves the row unchanged is excluded from the
  /// affected-row count, as MySQL and MariaDB require.
  pub skip_unchanged_update: bool,
  /// Whether a multi-row statement may update the same conflicting row more
  /// than once instead of raising [`Error::DuplicateConflictRow`].
  pub allow_repeat_update: bool,
}

/// `RETURNING` projection.
#[derive(Clone, Debug, Default)]
pub struct ReturningSpec {
  /// Projected items.
  pub item_li: Vec<ScalarExpr>,
  /// Evaluate against the concatenated `OLD || NEW` row.
  ///
  /// The binder lays `NEW` out one table width after `OLD`, so each item
  /// selects exactly one side; plain `RETURNING` leaves this `false`.
  pub old_new: bool,
  /// `RETURNING ... INTO` targets in item order; empty without `INTO`.
  pub returning_into_li: Vec<ParamRef>,
  /// Implicit system columns appended after the user columns.
  pub sys_col_li: Vec<SystemColumn>,
}

/// Static schema of one `INSERT` target.
#[derive(Clone, Debug)]
pub struct InsertCfg {
  /// Columns present in each input row.
  pub col_li: Vec<ColId>,
  /// Full table column order.
  pub table_col_li: Vec<ColId>,
  /// Primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

/// One row that conflicts with the proposed insert.
pub(crate) struct ConflictHit<'a> {
  /// Bound conflict clause.
  pub spec: &'a ConflictSpec,
  /// Existing conflicting row handle.
  pub handle: &'a Handle,
  /// Latest committed payload of that row, read under the lock.
  pub fresh: &'a FreshRow,
}

/// One conflict action to apply plus the row context it was probed with.
pub(crate) struct ConflictApply<'a> {
  /// Conflicting row and its bound clause.
  pub hit: ConflictHit<'a>,
  /// Proposed row that triggered the conflict.
  pub proposed_row: &'a [OwnedDatum],
  /// Child partition the proposed row was probed in.
  pub routed: Option<&'a PartitionTarget>,
}

impl<B: KvStore> InsertExec<B> {
  /// Restricts `ON CONFLICT` to the unique indexes inferred for an expression
  /// arbiter such as `ON CONFLICT ((lower(email)))`.
  #[must_use]
  pub fn with_arbiter_index_li(mut self, mut index_li: Vec<IndexId>) -> Self {
    index_li.sort_unstable();
    index_li.dedup();
    self.arbiter_index_li = index_li;
    self
  }

  /// Attaches the correlated subqueries re-evaluated against every locked row.
  #[must_use]
  pub fn with_correlated(mut self, corr: DmlCorrelatedSubquery<B>) -> Self {
    self.correlated = Some(Box::new(corr));
    self
  }

  /// Locks the primary key and every maintained unique index key of the
  /// proposed row, then probes the arbiter before any other constraint.
  ///
  /// Locking before the probe closes the race between an optimistic probe and
  /// a concurrent committer: the lock either waits for that transaction or
  /// returns its committed index entry. With `probe_remote == false` the rows
  /// only inspect the local write overlay, so a plain single-row insert pays no
  /// extra round trip and lets `Assertion::NotExist` reject a committed
  /// duplicate as `23505`.
  async fn find_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &self,
    host: &H,
    full_row: &DataRow,
    routed: Option<&PartitionTarget>,
    probe_remote: bool,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<(Handle, FreshRow)>> {
    let (store, projection, pk_col_li): (&TableStore, &[ColId], Vec<ColId>) = match routed {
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
    // A routed child may reorder or rename its columns, so the probe row and
    // the probe slots follow its full projection rather than the parent order.
    let child_full;
    let routed_row;
    let (probe_proj, probe_row): (&[ColId], &[OwnedDatum]) = match routed {
      Some(target) => {
        child_full = store.full_projection();
        routed_row = project_into(&child_full, &target.projection, full_row, store);
        (child_full.as_slice(), routed_row.as_slice())
      }
      None => (projection, full_row),
    };
    // A primary-key-less table gets its handle when the row is finally
    // written, so the probe never allocates a synthetic row id it may discard.
    let handle = if pk_col_li.is_empty() {
      None
    } else {
      // The physical target resolves the handle even for a routed child, so a
      // NULL primary key reports `23502` instead of a shape error.
      Some(host.resolve_handle(store, probe_proj, probe_row, &pk_col_li)?)
    };
    let owned_probe;
    let probe_li = if routed.is_some() {
      owned_probe = compile_probe_li(store, probe_proj)?;
      owned_probe.as_slice()
    } else {
      self.probe_li.as_slice()
    };
    let probe_slot_li = unique_probe_key_slot_li(probe_li, probe_proj, probe_row)?;
    let mut key_li = Vec::with_capacity(
      usize::from(handle.is_some()).saturating_add(probe_slot_li.iter().flatten().count()),
    );
    if let Some(handle) = &handle {
      key_li.push(store.row_key(handle));
    }
    key_li.extend(probe_slot_li.iter().flatten().cloned());
    ctx.checkpoint().await?;
    let mut txn = self.txn.lease().map_err(Error::from)?;
    // Pin the child descriptor version before any probe or write reaches it.
    if let Some(target) = routed {
      txn.set_schema_fence(target.fence);
    }
    // A negative partial-unique probe must join the serializable read set
    // before any row is written or locked.
    host.track_predicate_epoch(&mut txn, store).await?;
    if !probe_remote {
      // A plain single-row insert only has to reject a duplicate this
      // transaction already wrote; a committed duplicate is rejected by the
      // `NotExist` prewrite assertion and surfaces as `23505`.
      let local_hit = txn.overlay().is_some_and(|overlay| {
        key_li.iter().any(|key| {
          overlay
            .get(key.as_slice())
            .and_then(|stack| stack.last())
            .is_some_and(|entry| entry.value.is_some())
        })
      });
      if local_hit {
        return Err(Error::DuplicateKey);
      }
      // A pipelined flush moves earlier writes of this transaction into the
      // KV write buffer and clears the overlay, so the flushed keys must be
      // read back through the merged transaction view before accepting the
      // row.
      if key_li.iter().any(|key| txn.is_flushed_key(key)) {
        let raw_li = ctx
          .race(txn.batch_get(&key_li))
          .await?
          .map_err(Error::from)?;
        if raw_li.into_iter().any(|raw| raw.is_some()) {
          return Err(Error::DuplicateKey);
        }
      }
      return Ok(None);
    }
    // One batched lock-and-fetch closes the optimistic-probe race and returns
    // the committed payload of every candidate at once.
    let raw_li = if key_li.is_empty() {
      Vec::new()
    } else if txn.can_pipeline() {
      ctx
        .race(txn.batch_get(&key_li))
        .await?
        .map_err(Error::from)?
    } else {
      ctx
        .race(txn.batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block))
        .await?
        .map_err(Error::from)?
    };
    let pk_key_cnt = usize::from(handle.is_some());
    let pk_raw = pk_key_cnt
      .eq(&1)
      .then(|| raw_li.first().cloned().flatten())
      .flatten();
    // Align the fetched payloads one-to-one with the probe list: a probe that
    // produced no key contributes a `None` slot but no lock key, so a plain
    // skip would shift every later probe.
    let mut probe_raw_li = Vec::with_capacity(probe_slot_li.len());
    let mut cursor = pk_key_cnt;
    for slot in &probe_slot_li {
      if slot.is_some() {
        probe_raw_li.push(raw_li.get(cursor).cloned().flatten());
        cursor = cursor.saturating_add(1);
      } else {
        probe_raw_li.push(None);
      }
    }
    let prefetch = PrefetchedKeyLi {
      probe_raw_li: &probe_raw_li,
    };
    // The arbiter is bound against parent column identifiers, so a routed
    // child needs it remapped before it can match a child index.
    let remapped_arbiter;
    let column_arbiter = match (self.conflict_target.as_deref(), routed) {
      (Some(col_li), Some(target)) => {
        remapped_arbiter = {
          let mut mapped = remap_pk_col_li(&self.cfg.table_col_li, &target.projection, col_li);
          mapped.sort_unstable();
          mapped.dedup();
          mapped
        };
        Some(remapped_arbiter.as_slice()).filter(|col_li| !col_li.is_empty())
      }
      (Some(col_li), None) => Some(col_li).filter(|col_li| !col_li.is_empty()),
      (None, _) => None,
    };
    // A routed child owns its own index identifiers, so map every parent
    // arbiter index id onto the matching child index before probing.
    let arbiter_index_li = if routed.is_some() {
      remap_arbiter_index_li(self.store.meta(), store.meta(), &self.arbiter_index_li)
    } else {
      self.arbiter_index_li.clone()
    };
    let mut sorted_pk = pk_col_li.clone();
    sorted_pk.sort_unstable();
    sorted_pk.dedup();
    let pk_arbiter = match column_arbiter {
      None => arbiter_index_li.is_empty(),
      Some(col_li) => arbiter_index_li.is_empty() && col_li == sorted_pk.as_slice(),
    };
    let arbiter = match column_arbiter {
      Some(col_li) if arbiter_index_li.is_empty() => ArbiterFilter::Column(col_li),
      _ if !arbiter_index_li.is_empty() => ArbiterFilter::Index(&arbiter_index_li),
      _ => ArbiterFilter::All,
    };
    // The arbiter is probed first: a match skips the whole insert, so an
    // unrelated constraint that would also conflict is never reached.
    if pk_arbiter
      && let Some(handle) = &handle
      && let Some(raw) = pk_raw.clone()
    {
      let key = store.row_key(handle);
      let aad = RowKeyAad::new(txn.keyspace_id(), &key);
      let fresh = fresh_from_raw(store, raw, probe_proj, aad)?;
      return Ok(Some((handle.clone(), fresh)));
    }
    if let Some(found) = unique_conflict_detail(
      store,
      &mut txn,
      ConflictProbe {
        probe_li,
        own_handle: None,
        row: (probe_row, probe_proj),
        locked: true,
        prefetch: Some(&prefetch),
        arbiter,
      },
      ctx,
    )
    .await?
    {
      return Ok(Some((found.0, found.1)));
    }
    if column_arbiter.is_none() && arbiter_index_li.is_empty() {
      // A targetless conflict clause absorbs any constraint; there is no
      // remaining non-arbiter constraint to report.
      return Ok(None);
    }
    // No arbiter matched. Any other unique violation is a real `23505`.
    if !pk_arbiter && handle.is_some() && pk_raw.is_some() {
      return Err(Error::DuplicateKey);
    }
    let non_arbiter = match column_arbiter {
      Some(col_li) if arbiter_index_li.is_empty() => ArbiterFilter::NonColumn(col_li),
      _ if !arbiter_index_li.is_empty() => ArbiterFilter::NonIndex(&arbiter_index_li),
      _ => ArbiterFilter::All,
    };
    if unique_conflict_detail(
      store,
      &mut txn,
      ConflictProbe {
        probe_li,
        own_handle: None,
        row: (probe_row, probe_proj),
        locked: true,
        prefetch: Some(&prefetch),
        arbiter: non_arbiter,
      },
      ctx,
    )
    .await?
    .is_some()
    {
      return Err(Error::DuplicateKey);
    }
    Ok(None)
  }
}

/// Reorders a child-projection row into the parent column order.
///
/// `projection` maps every parent slot to the child column identifier, so the
/// result is aligned with the parent `TableMeta` column order even when the
/// child reordered or renamed its columns.
fn parent_order_row(full: &[ColId], projection: &[ColId], row: &[OwnedDatum]) -> DataRow {
  projection
    .iter()
    .map(|col| {
      full
        .iter()
        .position(|item| item == col)
        .and_then(|slot| row.get(slot).cloned())
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
}

/// Reorders `row` from `from_proj` into the destination `to_proj` order,
/// filling columns the source does not carry from the destination catalog.
fn project_into(
  to_proj: &[ColId],
  from_proj: &[ColId],
  row: &[OwnedDatum],
  store: &TableStore,
) -> DataRow {
  to_proj
    .iter()
    .map(|col| {
      from_proj
        .iter()
        .position(|item| item == col)
        .and_then(|slot| row.get(slot).cloned())
        .or_else(|| {
          let column = store.meta().column(*col)?;
          // A generated column never borrows its catalog text: the slot
          // stays `NULL` for the host refresh to derive from the row.
          if column.attgenerated != GeneratedKind::None {
            return None;
          }
          column.default_val.clone()
        })
        .unwrap_or(OwnedDatum::Null)
    })
    .collect()
}

/// Maps parent arbiter index identifiers onto a routed partition child.
///
/// ATTACH PARTITION inherits indexes under fresh child identifiers while
/// preserving their names, so the parent ids carried by the bound conflict
/// plan never address the child's probes directly.
fn remap_arbiter_index_li(
  parent: &anydb_catalog::TableMeta,
  child: &anydb_catalog::TableMeta,
  parent_index_li: &[IndexId],
) -> Vec<IndexId> {
  let mut out = Vec::with_capacity(parent_index_li.len());
  for parent_index_id in parent_index_li {
    let Some(parent_idx) = parent
      .index_li
      .iter()
      .find(|index| index.index_id == *parent_index_id)
    else {
      continue;
    };
    let Some(child_idx) = child.index_li.iter().find(|index| {
      index.unique
        && index
          .name
          .as_str()
          .eq_ignore_ascii_case(parent_idx.name.as_str())
    }) else {
      continue;
    };
    out.push(child_idx.index_id);
  }
  out.sort_unstable();
  out.dedup();
  out
}
