impl<B: KvStore> TableScanExec<B> {
  /// Creates a table scan over one [`TableStore`].
  pub fn new(
    store: TableStore,
    txn: SqlTxnHandle<B>,
    projection: Vec<ColId>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    let pending = DataChunk::new(out_ty.clone());
    Self {
      store_li: vec![store],
      store_idx: 0,
      parent_meta: None,
      txn,
      projection,
      decode_slot_li: None,
      filter_slot_li: Vec::new(),
      out_ty,
      sys_col_li: Vec::new(),
      residual: None,
      runtime_filter_li: Vec::new(),
      lock: None,
      start: None,
      stop: None,
      range_li: Vec::new(),
      range_idx: 0,
      reverse: false,
      limit: UNBOUNDED_SCAN_LIMIT,
      emitted: 0,
      pending,
      page_cursor: None,
      proj_cache: HashMap::default(),
      row_seq: 0,
      done: false,
    }
  }

  /// Limits column decoding to the referenced output slot indices while keeping
  /// the full `Self::out_ty` row width (unreferenced slots stay `NULL`).
  pub fn with_decode_slot_li(mut self, slot_li: Vec<usize>) -> Self {
    self.decode_slot_li = Some(slot_li);
    self
  }

  /// Supplies residual-filter projection slots so [`Self`] can decode filter columns
  /// before materializing remaining projected columns on surviving rows.
  pub fn with_filter_slot_li(mut self, slot_li: Vec<usize>) -> Self {
    self.filter_slot_li = slot_li;
    self
  }

  /// Requests `FOR UPDATE` / `FOR SHARE` style pessimistic row locks.
  pub fn with_lock(mut self, strength: LockStrength, policy: LockWait) -> Self {
    self.lock = Some((strength, policy));
    self
  }

  /// Replaces the scanned stores (used for declarative partitioned tables).
  pub fn with_store_li(mut self, store_li: Vec<TableStore>) -> Self {
    self.store_li = store_li;
    self.store_idx = 0;
    self
  }

  /// Attaches the parent table schema so child partitions with differing `ColId`s align cleanly.
  pub fn with_parent_meta(mut self, parent: TableMeta) -> Self {
    self.parent_meta = Some(parent);
    self
  }

  /// Appends implicit PostgreSQL system columns after the user projection.
  pub fn with_sys_col_li(mut self, sys_col_li: Vec<SystemColumn>) -> Self {
    self.sys_col_li = sys_col_li;
    self
  }

  /// Attaches a residual filter evaluated locally on each projected row.
  pub fn with_residual(mut self, residual: Predicate) -> Self {
    self.residual = Some(residual);
    self
  }

  /// Injects bounded join runtime filter predicates into this local table scan.
  pub(crate) fn inject_runtime_filter(&mut self, pred_li: &[ProbeFilterPred]) -> bool {
    if pred_li.is_empty()
      || self.emitted > 0
      || self.pending.row_len() > 0
      || self.page_cursor.is_some()
      || !self.runtime_filter_li.is_empty()
    {
      return false;
    }
    let prepared =
      prepare_scan_runtime_filters(pred_li, &mut self.decode_slot_li, &mut self.filter_slot_li);
    if prepared.is_empty() {
      return false;
    }
    if prepared
      .iter()
      .any(|p| matches!(p, ProbeFilterPred::AlwaysFalse))
    {
      self.done = true;
    }
    self.runtime_filter_li = prepared;
    true
  }

  /// Clamps the scanned key range to `[start, stop)`.
  pub fn with_bound(mut self, start: Vec<u8>, stop: Vec<u8>) -> Self {
    self.start = Some(start);
    self.stop = Some(stop);
    self
  }

  /// Sets the inclusive lower handle boundary for this scan.
  pub fn with_start(mut self, start: Vec<u8>) -> Self {
    self.start = Some(start);
    self
  }

  /// Sets the exclusive upper handle boundary for this scan.
  pub fn with_stop(mut self, stop: Vec<u8>) -> Self {
    self.stop = Some(stop);
    self
  }

  /// Configures multiple disjoint or prefix handle ranges to scan sequentially.
  ///
  /// Ranges are emitted in ascending bound order; when `reverse` is set the
  /// cursor starts from the last range so the concatenated stream stays
  /// globally ordered.
  pub fn with_range_li(mut self, range_li: TableRangeLi) -> Self {
    self.range_idx = if self.reverse {
      range_li.len().saturating_sub(1)
    } else {
      0
    };
    self.range_li = range_li;
    self
  }

  /// Scans each range in descending handle order when `reverse` is true.
  pub fn with_reverse(mut self, reverse: bool) -> Self {
    self.reverse = reverse;
    self.range_idx = if reverse {
      self.range_li.len().saturating_sub(1)
    } else {
      0
    };
    self
  }

  /// Caps the total row count emitted by the scan; zero short-circuits.
  pub fn with_limit(mut self, limit: u32) -> Self {
    self.limit = limit;
    self
  }

  /// Whether this scan targets a single unpartitioned table eligible for PK lookup join.
  pub fn is_pk_lookup_target(&self) -> bool {
    self.store_li.len() == 1
      && self.parent_meta.is_none()
      && self.sys_col_li.is_empty()
      && self.lock.is_none()
      && self.start.is_none()
      && self.stop.is_none()
      && self.range_li.is_empty()
      && self.limit == UNBOUNDED_SCAN_LIMIT
  }

  /// Base-table metadata when this scan targets a single unpartitioned table.
  pub fn single_meta(&self) -> Option<&TableMeta> {
    if self.store_li.len() == 1 && self.parent_meta.is_none() {
      self.store_li.first().map(TableStore::meta)
    } else {
      None
    }
  }

  /// Physical output order of one unpartitioned table scan.
  ///
  /// Partition unions walk child stores in route order and expose no order.
  /// Disjoint key ranges are visited in ascending bound order, or in reverse
  /// when the scan is reversed, so the concatenated stream keeps the primary
  /// key order of `reverse`.
  pub fn scan_order(&self) -> Option<ScanOrder> {
    let meta = self.single_meta()?;
    pk_scan_order(meta, self.reverse)
  }

  /// Projected column identifiers of this scan.
  pub fn projection(&self) -> &[ColId] {
    &self.projection
  }

  /// Releases internal parts for batched primary-key lookup joins when eligible.
  pub fn into_pk_lookup_part(self) -> Option<PlainScanPart<B>> {
    if !self.is_pk_lookup_target() {
      return None;
    }
    let store = self.store_li.into_iter().next()?;
    Some((store, self.txn, self.projection, self.residual, self.out_ty))
  }

  /// Releases internal parts for upgrading a carrier `TableScanExec` to `IndexMergeExec`.
  pub(crate) fn into_index_merge_part(self) -> Option<PlainScanPart<B>> {
    if self.store_li.len() != 1
      || self.parent_meta.is_some()
      || !self.sys_col_li.is_empty()
      || self.lock.is_some()
    {
      return None;
    }
    let store = self.store_li.into_iter().next()?;
    Some((store, self.txn, self.projection, self.residual, self.out_ty))
  }

  fn advance_cursor(&mut self) {
    let range_cnt = self.range_li.len().max(1);
    if self.reverse {
      if self.range_idx == 0 {
        self.range_idx = range_cnt.saturating_sub(1);
        self.store_idx = self.store_idx.saturating_add(1);
      } else {
        self.range_idx = self.range_idx.saturating_sub(1);
      }
    } else {
      self.range_idx = self.range_idx.saturating_add(1);
      if self.range_idx >= range_cnt {
        self.range_idx = 0;
        self.store_idx = self.store_idx.saturating_add(1);
      }
    }
    self.page_cursor = None;
    if self.store_idx >= self.store_li.len() {
      self.done = true;
    }
  }

  /// Advances the per-range resume cursor, or moves to the next range/store
  /// once a page returned fewer rows than requested.
  fn finish_page(
    &mut self,
    page_cnt: usize,
    last_key: Option<Vec<u8>>,
    scan_lim: u32,
    hit_limit: bool,
  ) -> Result<()> {
    if hit_limit {
      self.done = true;
      return Ok(());
    }
    if page_cnt < scan_lim as usize {
      self.advance_cursor();
      return Ok(());
    }
    let Some(last_key) = last_key else {
      self.advance_cursor();
      return Ok(());
    };
    // Scanned keys are physical `prefix || handle` keys, while the next bound
    // is a handle that `row_span` prefixes again; strip the prefix first.
    let Some(store) = self.store_li.get(self.store_idx) else {
      self.advance_cursor();
      return Ok(());
    };
    let mut handle = store
      .decode_row_handle(&last_key)
      .map_err(Error::from)?
      .encode_handle();
    if !self.reverse {
      handle.push(0);
    }
    self.page_cursor = Some(handle);
    Ok(())
  }

  /// Restarts the scan from the first range and store.
  pub fn reset(&mut self) {
    self.store_idx = 0;
    self.range_idx = if self.reverse {
      self.range_li.len().saturating_sub(1)
    } else {
      0
    };
    self.emitted = 0;
    self.pending = DataChunk::new(self.out_ty.clone());
    self.page_cursor = None;
    self.row_seq = 0;
    self.done = false;
    self.runtime_filter_li.clear();
    self.proj_cache.clear();
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let remaining = self.pending.row_len();
      if remaining >= DEFAULT_CHUNK_ROW_CNT || (remaining > 0 && self.done) {
        let take_cnt = DEFAULT_CHUNK_ROW_CNT.min(remaining);
        let head = self
          .pending
          .split_off_front(take_cnt)?
          .ok_or(Error::RowWidth)?;
        return Ok(Some(head));
      }
      if self.done {
        return Ok(None);
      }
      let Some(store) = self.store_li.get(self.store_idx) else {
        self.done = true;
        continue;
      };
      if self.limit == 0 {
        self.done = true;
        return Ok(None);
      }
      let remaining_lim = (self.limit as usize).saturating_sub(self.emitted);
      if remaining_lim == 0 {
        self.done = true;
        continue;
      }
      let (base_start, base_stop) = if self.range_li.is_empty() {
        (self.start.as_deref(), self.stop.as_deref())
      } else if let Some((s, e)) = self.range_li.get(self.range_idx) {
        (s.as_deref(), e.as_deref())
      } else {
        self.advance_cursor();
        continue;
      };
      let mut cur_start = base_start.map(<[u8]>::to_vec);
      let mut cur_stop = base_stop.map(<[u8]>::to_vec);
      if let Some(cursor) = &self.page_cursor {
        if self.reverse {
          cur_stop = Some(match cur_stop {
            Some(stop) if !stop.is_empty() => stop.min(cursor.clone()),
            _ => cursor.clone(),
          });
        } else {
          cur_start = Some(match cur_start {
            Some(start) if cursor.as_slice() > start.as_slice() => cursor.clone(),
            Some(start) => start,
            None => cursor.clone(),
          });
        }
      }
      let cur_start = cur_start.as_deref();
      let cur_stop = cur_stop.as_deref();
      // A residual filter or a late-materialization pass can reject almost
      // every scanned row, so bounding the page by the remaining output rows
      // would shrink it to one row per RPC. Keep a full page and let the
      // executor stop once enough rows survived instead.
      let scan_lim = if self.residual.is_some()
        || !self.filter_slot_li.is_empty()
        || !self.runtime_filter_li.is_empty()
      {
        u32::try_from(DEFAULT_CHUNK_ROW_CNT).map_err(|_| Error::ChunkOverflow)?
      } else {
        u32::try_from(DEFAULT_CHUNK_ROW_CNT.min(remaining_lim)).map_err(|_| Error::ChunkOverflow)?
      };
      let oid = store.meta().pg_oid;
      let user_len = self.projection.len();
      let total_len = user_len.saturating_add(self.sys_col_li.len());
      let same_schema = self
        .parent_meta
        .as_ref()
        .is_none_or(|parent| store.meta().table_id == parent.table_id);
      let effective_proj = effective_projection::<D>(
        &self.projection,
        self.parent_meta.as_ref(),
        store,
        &mut self.proj_cache,
      )?;

      if let Some((strength, policy)) = self.lock {
        let (keyspace_id, pair_li, is_rc) = {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          let keyspace_id = txn.keyspace_id();
          let rc = txn.isolation().is_read_committed();
          ctx.record_scan_request();
          let pair_li = ctx
            .race(cold_stack(store.scan_raw_dir(
              &mut txn,
              (cur_start, cur_stop),
              scan_lim,
              self.reverse,
            )))
            .await?
            .map_err(Error::from)?;
          (keyspace_id, pair_li, rc)
        };
        let decode_spec = LockedDecodeSpec {
          store,
          projection: effective_proj.as_ref(),
          sys_col_li: &self.sys_col_li,
          residual: self.residual.as_ref(),
        };
        let page_cnt = pair_li.len();
        let last_key = pair_li.last().map(|(key, _)| key.clone());
        let mut key_li: Vec<Vec<u8>> = Vec::with_capacity(page_cnt.min(remaining_lim));
        let mut hit_li: Vec<(DataRow, u64)> = Vec::with_capacity(page_cnt.min(remaining_lim));
        let mut truncated = false;
        for (idx, (raw_key, raw_val)) in pair_li.into_iter().enumerate() {
          self.row_seq = self.row_seq.saturating_add(1);
          let row_no = self.row_seq;
          let aad = RowKeyAad::new(keyspace_id, &raw_key);
          let Some(row) = decode_and_filter_row(
            &decode_spec,
            &raw_val,
            aad,
            row_no,
            &self.runtime_filter_li,
            ctx,
          )?
          else {
            continue;
          };
          key_li.push(raw_key);
          hit_li.push((row, row_no));
          if key_li.len() >= remaining_lim {
            truncated = idx.saturating_add(1) < page_cnt;
            break;
          }
        }
        let fresh_li = if key_li.is_empty() {
          Vec::new()
        } else {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          ctx.record_scan_request();
          ctx
            .race(txn.batch_get_for_update(&key_li, strength, policy))
            .await?
            .map_err(Error::from)?
        };
        let mut hit_limit = false;
        for ((raw_key, (mut row, row_no)), fresh_opt) in key_li.iter().zip(hit_li).zip(fresh_li) {
          let Some(fresh_raw) = fresh_opt else {
            continue;
          };
          if is_rc {
            let aad = RowKeyAad::new(keyspace_id, raw_key.as_slice());
            let Some(fresh_row) = decode_and_filter_row(
              &decode_spec,
              &fresh_raw,
              aad,
              row_no,
              &self.runtime_filter_li,
              ctx,
            )?
            else {
              continue;
            };
            row = fresh_row;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_owned_li(&row)?;
          if self.emitted >= self.limit as usize {
            hit_limit = true;
            break;
          }
        }
        if truncated && !hit_limit {
          let resume_key = key_li.last().cloned().or(last_key);
          self.finish_page(scan_lim as usize, resume_key, scan_lim, false)?;
        } else {
          self.finish_page(page_cnt, last_key, scan_lim, hit_limit)?;
        }
        continue;
      }

      // Two-phase selective late materialization: evaluate `residual` using only
      // filter-referenced slots before decoding the remaining projected columns.
      if same_schema
        && self.sys_col_li.is_empty()
        && !self.filter_slot_li.is_empty()
        && self.residual.is_some()
      {
        let rest_slot_li: Vec<usize> = match &self.decode_slot_li {
          Some(active) => active
            .iter()
            .copied()
            .filter(|slot| !self.filter_slot_li.contains(slot))
            .collect(),
          None => (0..user_len)
            .filter(|slot| !self.filter_slot_li.contains(slot))
            .collect(),
        };
        if !rest_slot_li.is_empty() {
          let (keyspace_id, pair_li) = {
            ctx.checkpoint().await?;
            let mut txn = self.txn.lease().map_err(Error::from)?;
            let keyspace_id = txn.keyspace_id();
            ctx.record_scan_request();
            let pair_li = ctx
              .race(cold_stack(store.scan_raw_dir(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                self.reverse,
              )))
              .await?
              .map_err(Error::from)?;
            (keyspace_id, pair_li)
          };
          let page_cnt = pair_li.len();
          let last_key = pair_li.last().map(|(key, _)| key.clone());
          let mut hit_li = Vec::with_capacity(pair_li.len().min(remaining_lim));
          for (key, raw) in pair_li {
            let prepared = store
              .prepare_row(&raw, RowKeyAad::new(keyspace_id, &key))
              .map_err(Error::from)?;
            let mut row = vec![OwnedDatum::Null; user_len];
            prepared
              .decode_slot_li(&self.projection, &self.filter_slot_li, &mut row)
              .map_err(Error::from)?;
            if let Some(residual) = &self.residual
              && !residual.matches_in(&row, ctx)?
            {
              continue;
            }
            if !self.runtime_filter_li.is_empty()
              && !probe_filter_matches_row(&self.runtime_filter_li, &row)
            {
              continue;
            }
            prepared
              .decode_slot_li(&self.projection, &rest_slot_li, &mut row)
              .map_err(Error::from)?;
            if !self.runtime_filter_li.is_empty()
              && !probe_filter_matches_row(&self.runtime_filter_li, &row)
            {
              continue;
            }
            hit_li.push(row);
            if hit_li.len() >= remaining_lim {
              break;
            }
          }
          self.finish_page(page_cnt, last_key, scan_lim, false)?;
          for row in hit_li {
            self.emitted = self.emitted.saturating_add(1);
            self.pending.push_owned_li(&row)?;
            if self.emitted >= self.limit as usize {
              self.done = true;
              break;
            }
          }
          continue;
        }
      }

      // The persisted `xmin` lives in the row trailer, which the sparse
      // projection path discards, so an `xmin` request uses the raw path.
      if same_schema
        && !self.sys_col_li.contains(&SystemColumn::Xmin)
        && let Some(slot_li) = &self.decode_slot_li
      {
        let pair_li = {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          ctx.record_scan_request();
          if self.reverse {
            ctx
              .race(cold_stack(store.scan_sparse_reverse(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
                slot_li,
              )))
              .await?
              .map_err(Error::from)?
          } else {
            ctx
              .race(cold_stack(store.scan_sparse(
                &mut txn,
                (cur_start, cur_stop),
                scan_lim,
                &self.projection,
                slot_li,
              )))
              .await?
              .map_err(Error::from)?
          }
        };
        let slot_li_cloned = slot_li.clone();
        let page_cnt = pair_li.len();
        let last_key = pair_li.last().map(|(key, _)| key.clone());
        let mut hit_limit = false;
        for (_, mut row) in pair_li {
          self.row_seq = self.row_seq.saturating_add(1);
          let row_no = self.row_seq;
          if !self.sys_col_li.is_empty() {
            row.resize(total_len, OwnedDatum::Null);
            for (sys_idx, sys) in self.sys_col_li.iter().enumerate() {
              let slot = user_len.saturating_add(sys_idx);
              if slot_li_cloned.contains(&slot) {
                row[slot] = match sys {
                  SystemColumn::TableOid => OwnedDatum::Oid(oid),
                  // `xmin` requests never take this sparse path.
                  SystemColumn::Xmin => OwnedDatum::Null,
                  SystemColumn::Xmax | SystemColumn::Cmin | SystemColumn::Cmax => {
                    OwnedDatum::Uint4(0)
                  }
                  SystemColumn::Ctid => OwnedDatum::Text(ctid_text(row_no)),
                };
              }
            }
          }
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          if !self.runtime_filter_li.is_empty()
            && !probe_filter_matches_row(&self.runtime_filter_li, &row)
          {
            continue;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_owned_li(&row)?;
          if self.emitted >= self.limit as usize {
            hit_limit = true;
            break;
          }
        }
        self.finish_page(page_cnt, last_key, scan_lim, hit_limit)?;
        continue;
      }

      if same_schema {
        let (keyspace_id, pair_li) = {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          let keyspace_id = txn.keyspace_id();
          ctx.record_scan_request();
          let pair_li = ctx
            .race(cold_stack(store.scan_raw_dir(
              &mut txn,
              (cur_start, cur_stop),
              scan_lim,
              self.reverse,
            )))
            .await?
            .map_err(Error::from)?;
          (keyspace_id, pair_li)
        };
        let page_cnt = pair_li.len();
        let last_key = pair_li.last().map(|(key, _)| key.clone());
        let mut hit_limit = false;
        for (key, raw) in pair_li {
          self.row_seq = self.row_seq.saturating_add(1);
          let row_no = self.row_seq;
          let (mut row, xmin) = store
            .decode_projected_with_xmin(&raw, &self.projection, RowKeyAad::new(keyspace_id, &key))
            .map_err(Error::from)?;
          if !self.sys_col_li.is_empty() {
            append_sys_col(&mut row, &self.sys_col_li, oid, row_no, xmin);
          }
          if let Some(residual) = &self.residual
            && !residual.matches_in(&row, ctx)?
          {
            continue;
          }
          if !self.runtime_filter_li.is_empty()
            && !probe_filter_matches_row(&self.runtime_filter_li, &row)
          {
            continue;
          }
          self.emitted = self.emitted.saturating_add(1);
          self.pending.push_owned_li(&row)?;
          if self.emitted >= self.limit as usize {
            hit_limit = true;
            break;
          }
        }
        self.finish_page(page_cnt, last_key, scan_lim, hit_limit)?;
        continue;
      }
      let decode_proj: Option<Vec<ColId>> = self.decode_slot_li.as_ref().map(|slot_li| {
        let mut proj = Vec::with_capacity(slot_li.len());
        for &slot in slot_li {
          if let Some(&col_id) = effective_proj.get(slot)
            && !proj.contains(&col_id)
          {
            proj.push(col_id);
          }
        }
        proj
      });
      let scan_proj = decode_proj.as_deref().unwrap_or(effective_proj.as_ref());
      let (keyspace_id, pair_li) = {
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        let keyspace_id = txn.keyspace_id();
        ctx.record_scan_request();
        let pair_li = ctx
          .race(cold_stack(store.scan_raw_dir(
            &mut txn,
            (cur_start, cur_stop),
            scan_lim,
            self.reverse,
          )))
          .await?
          .map_err(Error::from)?;
        (keyspace_id, pair_li)
      };
      let page_cnt = pair_li.len();
      let last_key = pair_li.last().map(|(key, _)| key.clone());
      let mut hit_limit = false;
      for (key, raw) in pair_li {
        let (value_li, xmin) = store
          .decode_with_xmin(&raw, scan_proj, RowKeyAad::new(keyspace_id, &key))
          .map_err(Error::from)?;
        self.row_seq = self.row_seq.saturating_add(1);
        let row_no = self.row_seq;
        let row = if let Some(slot_li) = &self.decode_slot_li {
          let mut sparse = vec![OwnedDatum::Null; total_len];
          for (col_id, val) in value_li {
            let mut val_opt = Some(val);
            let mut first_slot: Option<usize> = None;
            for &slot in slot_li {
              if slot < user_len && effective_proj[slot] == col_id {
                if let Some(moved) = val_opt.take() {
                  sparse[slot] = moved;
                  first_slot = Some(slot);
                } else if let Some(first) = first_slot {
                  sparse[slot] = sparse[first].clone();
                }
              }
            }
          }
          for (sys_idx, sys) in self.sys_col_li.iter().enumerate() {
            let slot = user_len.saturating_add(sys_idx);
            if slot_li.contains(&slot) {
              sparse[slot] = match sys {
                SystemColumn::TableOid => OwnedDatum::Oid(oid),
                SystemColumn::Xmin => OwnedDatum::Uint4(xmin as u32),
                SystemColumn::Xmax | SystemColumn::Cmin | SystemColumn::Cmax => {
                  OwnedDatum::Uint4(0)
                }
                SystemColumn::Ctid => OwnedDatum::Text(ctid_text(row_no)),
              };
            }
          }
          sparse
        } else {
          let mut full = project_row_owned(value_li, effective_proj.as_ref());
          append_sys_col(&mut full, &self.sys_col_li, oid, row_no, xmin);
          full
        };
        if let Some(residual) = &self.residual
          && !residual.matches_in(&row, ctx)?
        {
          continue;
        }
        if !self.runtime_filter_li.is_empty()
          && !probe_filter_matches_row(&self.runtime_filter_li, &row)
        {
          continue;
        }
        self.emitted = self.emitted.saturating_add(1);
        self.pending.push_owned_li(&row)?;
        if self.emitted >= self.limit as usize {
          hit_limit = true;
          break;
        }
      }
      self.finish_page(page_cnt, last_key, scan_lim, hit_limit)?;
    }
  }
}
