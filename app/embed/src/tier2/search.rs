//! Full-text GIN and KV HNSW index registry.

use super::*;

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

  /// Returns registered `(col_id, delta_len)` pairs for HNSW indexes on `table_id`.
  pub fn hnsw_info_li(&self, table_id: u64) -> Vec<(ColId, usize)> {
    self
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((t, _), _)| *t == table_id)
      .map(|(_, entry)| (entry.col_id, entry.index.delta_len()))
      .collect()
  }

  /// Restores persisted Tier-2 metadata after object-level catalog reload.
  ///
  /// `resolve_schema` maps a persisted `(tenant_id, db_id, schema_id)` back to
  /// its schema name so every routine is registered in the schema it was
  /// created in. `expression_of` classifies a GIN key as raw text (expression
  /// index or plain text column); the flag is derived from the catalog, not
  /// persisted.
  pub(crate) fn restore_catalog_state(
    &self,
    state: LoadedCatalog,
    resolve_schema: impl Fn(TenantId, DatabaseId, SchemaId) -> String,
    expression_of: impl Fn(u64, ColId) -> bool,
    build_hnsw: impl Fn(HnswEntrySnapshot) -> Option<KvHnswIndex<KvBackend>>,
  ) {
    let LoadedCatalog {
      routine_li,
      trigger_li,
      policy_li,
      part_li,
      gin_li,
      hnsw_li,
      ..
    } = state;
    self.func_map.borrow_mut().clear();
    self.sql_func_map.borrow_mut().clear();
    self.func_src_map.borrow_mut().clear();
    self.routine_meta_map.borrow_mut().clear();
    for (tenant_id, db_id, schema_id, object_id, src) in routine_li {
      let schema_name = resolve_schema(tenant_id, db_id, schema_id);
      if let Ok(sig_text) = self.register_source_sig_in(tenant_id, db_id, &src, &schema_name, true)
      {
        self.record_routine_meta(tenant_id, db_id, &sig_text, schema_id, object_id);
      }
    }

    let mut trig_map = self.trigger_map.borrow_mut();
    let mut trig_id_map = self.trigger_id_map.borrow_mut();
    trig_map.clear();
    trig_id_map.clear();
    for item in trigger_li {
      let lower = item.meta.name.as_str().to_ascii_lowercase();
      trig_id_map.insert((item.table_id, lower), item.object_id);
      let entry = trig_map.entry(item.table_id).or_default();
      entry.retain(|prev| prev.name != item.meta.name);
      entry.push(item.meta);
    }
    drop(trig_id_map);
    drop(trig_map);

    let mut pol_map = self.policy_map.borrow_mut();
    let mut pol_id_map = self.policy_id_map.borrow_mut();
    pol_map.clear();
    pol_id_map.clear();
    for item in policy_li {
      pol_id_map.insert((item.table_id, item.lower_name), item.object_id);
      let entry = pol_map.entry(item.table_id).or_default();
      entry.retain(|prev| prev.id != item.rls_policy.id);
      entry.push(item.rls_policy);
    }
    drop(pol_id_map);
    drop(pol_map);

    self.part_map.borrow_mut().clear();
    for (tenant_id, db_id, part) in part_li {
      let root = PartitionRoot {
        tenant_id,
        db_id,
        table: &part.parent,
        root_table_id: part.root_table_id,
        root_phys_table_id: part.root_phys_table_id,
      };
      if self
        .create_partition_scheme(root, part.key_col_li, part.strategy)
        .is_ok()
      {
        for (child_name, meta, bound) in part.child_li {
          let _ = self.attach_partition(
            root,
            PartitionChild {
              name: child_name,
              table_id: meta.table_id,
              phys_table_id: meta.phys_table_id,
              bound,
            },
          );
        }
      }
    }

    self.gin_map.borrow_mut().clear();
    for gin in gin_li {
      let expression = expression_of(gin.table_id, gin.col_id);
      let _ = self.register_gin_named(GinSpec {
        table_id: gin.table_id,
        index_id: gin.index_id,
        phys_table_id: gin.phys_table_id,
        col_id: gin.col_id,
        tokenizer: gin.tokenizer,
        expression,
        index_name: gin.index_name,
      });
    }

    self.hnsw_map.borrow_mut().clear();
    for hnsw in hnsw_li {
      let table_id = hnsw.table_id;
      let index_id = hnsw.index_id;
      let col_id = hnsw.col_id;
      let metric = hnsw.metric;
      let index_name = hnsw.index_name.clone();
      if let Some(index) = build_hnsw(hnsw) {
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
