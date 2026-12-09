//! Full-text GIN and KV HNSW index registry.

use super::*;

/// Catalog lookups one database restore needs from its caller.
pub(crate) struct RestoreHooks<RS, EO, BH> {
  /// Resolves a schema identifier to its name inside the database.
  pub resolve_schema: RS,
  /// Whether a GIN column indexes raw text rather than a parsed vector.
  pub expression_of: EO,
  /// Builds one KV-backed HNSW index from its persisted descriptor.
  pub build_hnsw: BH,
}

impl Tier2State {
  /// Registers a Sharded GIN index for `(table_id, index_id, col_id)`.
  pub fn register_gin(
    &self,
    table_id: u64,
    index_id: u64,
    phys_table_id: i64,
    col_id: ColId,
    tokenizer: TsConfig,
  ) -> Result<(), String> {
    self.register_gin_named(GinSpec {
      table_id,
      index_id,
      phys_table_id,
      col_id,
      tokenizer,
      expression: true,
      index_name: String::new(),
    })
  }

  /// Registers a named Sharded GIN index from [`GinSpec`].
  pub(crate) fn register_gin_named(&self, spec: GinSpec) -> Result<(), String> {
    let cfg = GinConfig::new(spec.phys_table_id, IndexId::new(spec.index_id), None)
      .with_tokenizer(spec.tokenizer);
    let gin = Rc::new(ShardedGin::new(cfg).map_err(|err| err.to_string())?);
    self.gin_map.borrow_mut().insert(
      (spec.table_id, spec.index_id),
      GinEntry {
        gin,
        col_id: spec.col_id,
        phys_table_id: spec.phys_table_id,
        tokenizer: spec.tokenizer,
        expression: spec.expression,
        index_name: spec.index_name,
      },
    );
    Ok(())
  }

  /// Removes any GIN index matching `name` whose table belongs to the caller.
  ///
  /// `belongs_to_db` filters by logical table id so a `DROP INDEX` in one
  /// database can never evict a same-named index owned by another database.
  pub(crate) fn drop_gin_by_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    if name.is_empty() {
      return None;
    }
    let mut map = self.gin_map.borrow_mut();
    let mut removed_table = None;
    map.retain(|(table_id, _), entry| {
      if belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name) {
        removed_table = Some(*table_id);
        false
      } else {
        true
      }
    });
    removed_table
  }

  /// Returns the owning table of a GIN index matching `name`.
  pub(crate) fn gin_table_of_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    self
      .gin_map
      .borrow()
      .iter()
      .find(|((table_id, _), entry)| {
        belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name)
      })
      .map(|((table_id, _), _)| *table_id)
  }

  /// Returns the owning table of an HNSW index matching `name`.
  pub(crate) fn hnsw_table_of_name(
    &self,
    name: &str,
    belongs_to_db: impl Fn(u64) -> bool,
  ) -> Option<u64> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .find(|((table_id, _), entry)| {
        belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name)
      })
      .map(|((table_id, _), _)| *table_id)
  }

  /// Exports every GIN index snapshot owned by `table_id`.
  pub(crate) fn gin_snapshot_li_for_table(&self, table_id: u64) -> Vec<GinEntrySnapshot> {
    self
      .gin_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), _entry)| *tid == table_id)
      .map(|((tid, index_id), entry)| GinEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.phys_table_id,
        col_id: entry.col_id,
        tokenizer: entry.tokenizer,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Registers a pre-built KV HNSW index instance on `(table_id, index_id)`.
  pub(crate) fn register_hnsw_built(&self, req: HnswBuiltReq) {
    self.hnsw_map.borrow_mut().insert(
      (req.table_id, req.index_id),
      HnswEntry {
        index: req.index,
        col_id: req.col_id,
        metric: req.metric,
        index_name: req.index_name,
      },
    );
  }

  /// Exports every HNSW index snapshot owned by `table_id`.
  pub(crate) fn hnsw_snapshot_li_for_table(&self, table_id: u64) -> Vec<HnswEntrySnapshot> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .filter(|&((tid, _index_id), _entry)| *tid == table_id)
      .map(|((tid, index_id), entry)| HnswEntrySnapshot {
        table_id: *tid,
        index_id: *index_id,
        phys_table_id: entry.index.spec().phys_table_id,
        scope_id: entry.index.spec().scope_id,
        col_id: entry.col_id,
        metric: entry.metric,
        index_name: entry.index_name.clone(),
      })
      .collect()
  }

  /// Whether `table_id` owns any registered HNSW index.
  pub fn has_hnsw(&self, table_id: u64) -> bool {
    self.hnsw_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Removes any HNSW index matching `name` whose table belongs to the caller.
  pub(crate) fn drop_hnsw_by_name(&self, name: &str, belongs_to_db: impl Fn(u64) -> bool) -> bool {
    if name.is_empty() {
      return false;
    }
    let mut map = self.hnsw_map.borrow_mut();
    let before = map.len();
    map.retain(|(table_id, _), entry| {
      !(belongs_to_db(*table_id) && entry.index_name.eq_ignore_ascii_case(name))
    });
    map.len() != before
  }

  /// Drops every HNSW index owned by `table_id`.
  pub fn drop_table_hnsw(&self, table_id: u64) {
    self
      .hnsw_map
      .borrow_mut()
      .retain(|(t, _), _| *t != table_id);
  }

  /// Restores the Tier-2 state of exactly one database.
  ///
  /// Only entries owned by `(tenant_id, db_id)` and by the table ids of that
  /// database are replaced; routines, partitions and indexes of every other
  /// database stay resident.
  pub(crate) fn restore_db_state<RS, EO, BH>(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    old_table_id_li: &[u64],
    state: &LoadedDb,
    hooks: RestoreHooks<RS, EO, BH>,
  ) where
    RS: Fn(SchemaId) -> String,
    EO: Fn(u64, ColId) -> bool,
    BH: Fn(&HnswEntrySnapshot) -> Option<KvHnswIndex<KvBackend>>,
  {
    let mut table_set: HashSet<u64> = old_table_id_li.iter().copied().collect();
    for (_, table) in &state.table_li {
      table_set.insert(table.meta.table_id.get());
    }
    self.evict_table_li(&table_set);
    self.evict_db_scope(tenant_id, db_id);

    for (schema_id, object_id, src, owner_role_id) in &state.routine_li {
      let schema_name = (hooks.resolve_schema)(*schema_id);
      if let Ok(sig_text) = self.register_source_sig_in(tenant_id, db_id, src, &schema_name, true) {
        self.record_routine_meta(tenant_id, db_id, &sig_text, *schema_id, *object_id);
        if let Some(owner) = owner_role_id {
          self.record_routine_owner(tenant_id, db_id, &sig_text, *owner);
        }
      }
    }

    {
      let mut trig_map = self.trigger_map.borrow_mut();
      let mut trig_id_map = self.trigger_id_map.borrow_mut();
      for item in &state.trigger_li {
        let lower = item.meta.name.as_str().to_ascii_lowercase();
        trig_id_map.insert((item.table_id, lower), item.object_id);
        let entry = trig_map.entry(item.table_id).or_default();
        entry.retain(|prev| prev.name != item.meta.name);
        entry.push(item.meta.clone());
      }
    }

    {
      let mut pol_map = self.policy_map.borrow_mut();
      let mut pol_id_map = self.policy_id_map.borrow_mut();
      for item in &state.policy_li {
        pol_id_map.insert((item.table_id, item.lower_name.clone()), item.object_id);
        let entry = pol_map.entry(item.table_id).or_default();
        entry.retain(|prev| prev.id != item.rls_policy.id);
        entry.push(item.rls_policy.clone());
      }
    }

    for part in &state.part_li {
      let root = PartitionRoot {
        tenant_id,
        db_id,
        table: &part.parent,
        root_table_id: part.root_table_id,
        root_phys_table_id: part.root_phys_table_id,
      };
      if self
        .create_partition_scheme(
          root,
          part.key_col_li.clone(),
          part.key_kind_li.clone(),
          part.strategy,
        )
        .is_ok()
      {
        for (child_name, meta, bound) in &part.child_li {
          let _ = self.attach_partition(
            root,
            PartitionChild {
              name: child_name.clone(),
              table_id: meta.table_id,
              phys_table_id: meta.phys_table_id,
              bound: bound.clone(),
            },
          );
        }
      }
    }

    for gin in &state.gin_li {
      let expression = (hooks.expression_of)(gin.table_id, gin.col_id);
      let _ = self.register_gin_named(GinSpec {
        table_id: gin.table_id,
        index_id: gin.index_id,
        phys_table_id: gin.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name.clone(),
      });
    }

    for hnsw in &state.hnsw_li {
      let table_id = hnsw.table_id;
      let index_id = hnsw.index_id;
      let col_id = hnsw.col_id;
      let metric = hnsw.metric;
      let index_name = hnsw.index_name.clone();
      if let Some(index) = (hooks.build_hnsw)(hnsw) {
        self.register_hnsw_built(HnswBuiltReq {
          table_id,
          index_id,
          col_id,
          metric,
          index_name,
          index,
        });
      }
    }
  }

  /// Drops every routine, signature and partition of one database.
  pub(crate) fn evict_db_scope(&self, tenant_id: TenantId, db_id: DatabaseId) {
    self
      .func_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
    self
      .func_src_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
    self
      .sql_func_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
    self
      .routine_meta_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
    self
      .routine_owner_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
    self
      .part_map
      .borrow_mut()
      .retain(|(tenant, db, _), _| !(*tenant == tenant_id && *db == db_id));
  }

  /// Drops every table-scoped entry of the listed identifiers.
  fn evict_table_li(&self, table_id_li: &HashSet<u64>) {
    self
      .trigger_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .trigger_id_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .policy_map
      .borrow_mut()
      .retain(|table_id, _| !table_id_li.contains(table_id));
    self
      .policy_id_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .gin_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
    self
      .hnsw_map
      .borrow_mut()
      .retain(|(table_id, _), _| !table_id_li.contains(table_id));
  }

  /// Drops every Tier-2 entry owned by one table.
  pub(crate) fn evict_table(&self, tenant_id: TenantId, db_id: DatabaseId, table_id: u64) {
    let mut set = HashSet::default();
    set.insert(table_id);
    self.evict_table_li(&set);
    let _ = self.invalidate_partition_table(tenant_id, db_id, table_id);
  }

  /// Drops every GIN index owned by `table_id`.
  pub fn drop_table_gin(&self, table_id: u64) {
    self.gin_map.borrow_mut().retain(|(t, _), _| *t != table_id);
  }

  /// Whether `table_id` owns any registered GIN index.
  pub fn has_gin(&self, table_id: u64) -> bool {
    self.gin_map.borrow().keys().any(|(t, _)| *t == table_id)
  }

  /// Unique indexed columns of every GIN index on `table_id`.
  pub(crate) fn gin_col_id_li(&self, table_id: u64) -> Vec<ColId> {
    let map = self.gin_map.borrow();
    let mut col_li = Vec::new();
    for ((t, _), entry) in map.iter() {
      if *t == table_id && !col_li.contains(&entry.col_id) {
        col_li.push(entry.col_id);
      }
    }
    col_li
  }

  /// Registers the commit of `start_ts` before its KV commit suspends.
  ///
  /// The returned guard owns the registration until the staged GIN mutations
  /// are applied, so the window spans the real `commit().await` suspension.
  #[inline]
  pub(crate) fn gin_inflight_begin(&self, start_ts: u64) -> GinInflightGuard {
    let token = self.next_gin_inflight_token.get().wrapping_add(1);
    self.next_gin_inflight_token.set(token);
    self
      .gin_inflight_li
      .borrow_mut()
      .push(GinInflight { token, start_ts });
    GinInflightGuard {
      applied_ts: Rc::clone(&self.gin_applied_ts),
      inflight_li: Rc::clone(&self.gin_inflight_li),
      stale: Rc::clone(&self.gin_stale),
      token,
      resolved: false,
    }
  }

  /// Whether a commit started at or before `txn_start_ts` is still applying.
  #[inline]
  pub(crate) fn gin_inflight_conflict(&self, txn_start_ts: u64) -> bool {
    self
      .gin_inflight_li
      .borrow()
      .iter()
      .any(|entry| entry.start_ts <= txn_start_ts)
  }

  /// Whether a snapshot at `txn_start_ts` can trust the GIN index exactly.
  ///
  /// The index stores only the newest applied version of each document, so a
  /// snapshot older than the applied watermark cannot elide residuals. A commit
  /// that started at or before the snapshot may be durable while its GIN
  /// mutations are still pending, so its rows may be missing from the index.
  /// A cancelled commit with an unknown outcome disables elision entirely.
  #[inline]
  pub fn gin_snapshot_ready(&self, txn_start_ts: u64) -> bool {
    !self.gin_stale.get()
      && txn_start_ts >= self.gin_applied_ts.get()
      && !self.gin_inflight_conflict(txn_start_ts)
  }

  /// Builds the upsert operation of one captured row.
  pub(crate) fn gin_op_upsert(
    &self,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) -> Option<GinOp> {
    let col_li = self.gin_col_id_li(table_id);
    if col_li.is_empty() {
      return None;
    }
    let mut text_li = Vec::with_capacity(col_li.len());
    for (col_id, ord) in col_pos_li {
      if !col_li.contains(col_id) {
        continue;
      }
      if let Some(OwnedDatum::Text(text)) = row.get(*ord) {
        text_li.push((*col_id, text.to_string()));
      }
    }
    (!text_li.is_empty()).then(|| GinOp::Upsert {
      table_id,
      handle: handle.clone(),
      text_li,
    })
  }

  /// Builds the delete operation of one handle.
  pub(crate) fn gin_op_delete(&self, table_id: u64, handle: &Handle) -> Option<GinOp> {
    self.has_gin(table_id).then(|| GinOp::Delete {
      table_id,
      handle: handle.clone(),
    })
  }

  /// Applies transaction-local GIN mutations in statement order.
  pub(crate) async fn gin_apply_op_li(
    &self,
    store: &mut impl GinStore,
    alloc: &impl GinDocAlloc,
    ctx: GinWriteCtx,
    op_li: Vec<GinOp>,
  ) -> Result<(), String> {
    let write = GinWriteKey::new(
      GinDocKey::new(ctx.tenant_id, ctx.db_id),
      ctx.now_ms,
      ctx.budget,
    );
    for op in op_li {
      match op {
        GinOp::Upsert {
          table_id,
          handle,
          text_li,
        } => {
          // Clone the cheap index handles before awaiting so no `RefCell`
          // borrow is held across a store round trip.
          let entry_li: Vec<GinTextEntry> = {
            let map = self.gin_map.borrow();
            map
              .iter()
              .filter(|((table, _), _)| *table == table_id)
              .filter_map(|(_, entry)| {
                let (_, text) = text_li.iter().find(|(cid, _)| *cid == entry.col_id)?;
                Some(GinTextEntry {
                  gin: Rc::clone(&entry.gin),
                  tokenizer: entry.tokenizer,
                  expression: entry.expression,
                  text: text.clone(),
                })
              })
              .collect()
          };
          for entry in entry_li {
            // Expression indexes always tokenize raw text: a leading quote is
            // part of the document, not a serialized vector marker.
            let vector = if entry.expression {
              TsVector::from_text(&entry.text, entry.tokenizer)
            } else {
              parse_or_tokenize_vector(&entry.text, entry.tokenizer)
            };
            entry
              .gin
              .insert(store, alloc, write, &handle, &vector)
              .await
              .map_err(|err| err.to_string())?;
          }
        }
        GinOp::Delete { table_id, handle } => {
          let gin_li: Vec<Rc<ShardedGin>> = {
            let map = self.gin_map.borrow();
            map
              .iter()
              .filter(|((table, _), _)| *table == table_id)
              .map(|(_, entry)| Rc::clone(&entry.gin))
              .collect()
          };
          for gin in gin_li {
            gin
              .delete(store, &handle, ctx.budget)
              .await
              .map_err(|err| err.to_string())?;
          }
        }
      }
    }
    Ok(())
  }

  /// Searches the GIN index attached to `(table_id, col_id)`.
  pub async fn gin_search(
    &self,
    store: &mut impl GinStore,
    table_id: u64,
    col_id: ColId,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Option<Result<Vec<Handle>, String>> {
    self
      .gin_search_cfg(
        store,
        GinSearchReq {
          table_id,
          col_id,
          cfg: None,
          query,
          budget,
        },
      )
      .await
  }

  /// Searches the GIN index attached to `(table_id, col_id)` matching optional `req_cfg`.
  pub async fn gin_search_cfg(
    &self,
    store: &mut impl GinStore,
    req: GinSearchReq<'_>,
  ) -> Option<Result<Vec<Handle>, String>> {
    let GinSearchReq {
      table_id,
      col_id,
      cfg: req_cfg,
      query,
      budget,
    } = req;
    let gin = {
      let map = self.gin_map.borrow();
      map
        .iter()
        .find(|((table, _), entry)| {
          *table == table_id
            && entry.col_id == col_id
            && req_cfg.is_none_or(|cfg| entry.gin.config().covers_vector_cfg(cfg))
        })
        .map(|(_, entry)| Rc::clone(&entry.gin))
    };
    let gin = gin?;
    Some(
      gin
        .search_handle_li(store, query, budget)
        .await
        .map_err(|err| err.to_string()),
    )
  }
}
