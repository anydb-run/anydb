//! Valkey Hash commands over inline metadata and versioned external rows.
//!
//! Every mutation runs in one optimistic transaction that also reads the
//! metadata row, so a concurrent writer of the same container forces a
//! prewrite conflict instead of losing an update. Read commands share the
//! same transaction shape so logically expired fields can be removed lazily
//! and an empty container is dropped together with its pending GC task.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  hash::{
    HashField, HashViewCtx, field_index, hash_has_ttl, hash_inline_decode, hash_inline_live,
    hash_is_inline, hash_live, unique_field_li,
  },
  key::{KeyValue, counter_shard_of},
  number::{format_float, parse_f64, parse_i64},
  store::{View, pair_last_index_li},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HSET`: writes one or more field/value pairs and returns the new field count.
  pub async fn hset(&self, key: &[u8], pair_li: &[KeyValue]) -> Result<u64> {
    let idx_li = pair_last_index_li(pair_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    if meta.as_ref().is_some_and(ValkeyMeta::owns_external_rows) {
      self.share_meta(key, &mut mutation_li);
    }
    let now = self.now_ms(&view);
    let new_cnt = match &meta {
      None => {
        let field_li: Vec<HashField> = idx_li
          .iter()
          .map(|idx| HashField {
            expire_at_ms: 0,
            field: pair_li[*idx].0.clone(),
            value: pair_li[*idx].1.clone(),
          })
          .collect();
        let cnt = u64::try_from(field_li.len()).map_err(|_| Error::TooLarge)?;
        if !field_li.is_empty() {
          self
            .hash_store(key, None, field_li, 0, &mut mutation_li)
            .await?;
        }
        cnt
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut field_li, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let mut cnt = 0_u64;
        for idx in &idx_li {
          let (field, value) = &pair_li[*idx];
          if let Some(existing) = field_li
            .iter_mut()
            .find(|item| item.field.as_slice() == field.as_slice())
          {
            // `HSET` overwrites the value and clears any field-level TTL.
            existing.expire_at_ms = 0;
            existing.value = value.clone();
          } else {
            field_li.push(HashField {
              expire_at_ms: 0,
              field: field.clone(),
              value: value.clone(),
            });
            cnt += 1;
          }
        }
        self
          .hash_store(
            key,
            Some(meta),
            field_li,
            meta.expire_at_ms,
            &mut mutation_li,
          )
          .await?;
        cnt
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hset_external(&ctx, pair_li, &idx_li, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(new_cnt)
  }

  /// `HGET`: reads one field value.
  pub async fn hget(&self, key: &[u8], field: &[u8]) -> Result<Option<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    let now = self.now_ms(&view);
    let out = if hash_is_inline(&meta) {
      let field_li = self
        .hash_inline_read(key, &meta, now, &mut mutation_li)
        .await?;
      field_li
        .iter()
        .find(|item| item.field.as_slice() == field)
        .map(|item| item.value.clone())
    } else {
      let row = self
        .hash_field_row_li(&view, meta.version, &[field.to_vec()])
        .await?
        .into_iter()
        .next()
        .flatten();
      match row {
        Some((expire, value)) if hash_live(expire, now) => Some(value),
        Some((expire, _)) => {
          self.push_row_cleanup(meta.version, expire, field, &mut mutation_li);
          let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
          *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
          self
            .hash_counter_update(&view, key, &meta, &delta_by_slot, &mut mutation_li)
            .await?;
          None
        }
        None => None,
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `HMGET`: reads several field values, preserving request order.
  pub async fn hmget(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(vec![None; field_li.len()]);
    };
    let now = self.now_ms(&view);
    let mut out = Vec::with_capacity(field_li.len());
    if hash_is_inline(&meta) {
      let live = self
        .hash_inline_read(key, &meta, now, &mut mutation_li)
        .await?;
      for field in field_li {
        out.push(
          live
            .iter()
            .find(|item| item.field.as_slice() == field.as_slice())
            .map(|item| item.value.clone()),
        );
      }
    } else {
      let unique_li = unique_field_li(field_li);
      let row_li = self
        .hash_field_row_li(&view, meta.version, &unique_li)
        .await?;
      let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
      let mut value_li: Vec<Option<Vec<u8>>> = Vec::with_capacity(row_li.len());
      for (field, row) in unique_li.iter().zip(row_li) {
        match row {
          Some((expire, value)) if hash_live(expire, now) => value_li.push(Some(value)),
          Some((expire, _)) => {
            self.push_row_cleanup(meta.version, expire, field, &mut mutation_li);
            *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
            value_li.push(None);
          }
          None => value_li.push(None),
        }
      }
      if !delta_by_slot.is_empty() {
        self
          .hash_counter_update(&view, key, &meta, &delta_by_slot, &mut mutation_li)
          .await?;
      }
      for field in field_li {
        let idx = field_index(&unique_li, field)?;
        out.push(value_li.get(idx).cloned().flatten());
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `HSETNX`: writes one field only when it does not exist.
  pub async fn hsetnx(&self, key: &[u8], field: &[u8], value: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    if meta.as_ref().is_some_and(ValkeyMeta::owns_external_rows) {
      self.share_meta(key, &mut mutation_li);
    }
    let now = self.now_ms(&view);
    let applied = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: value.to_vec(),
        }];
        self
          .hash_store(key, None, field_li, 0, &mut mutation_li)
          .await?;
        true
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        if live.iter().any(|item| item.field.as_slice() == field) {
          if changed {
            self
              .hash_store(key, Some(meta), live, meta.expire_at_ms, &mut mutation_li)
              .await?;
          }
          false
        } else {
          live.push(HashField {
            expire_at_ms: 0,
            field: field.to_vec(),
            value: value.to_vec(),
          });
          self
            .hash_store(key, Some(meta), live, meta.expire_at_ms, &mut mutation_li)
            .await?;
          true
        }
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hsetnx_external(&ctx, field, value, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(applied)
  }

  /// `HDEL`: removes fields and drops the container once nothing is left.
  pub async fn hdel(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.owns_external_rows() {
      self.share_meta(key, &mut mutation_li);
    }
    let now = self.now_ms(&view);
    let mut requested: HashSet<&[u8]> = HashSet::default();
    for field in field_li {
      requested.insert(field.as_slice());
    }
    let cnt = if hash_is_inline(&meta) {
      self
        .hdel_inline(key, &meta, &requested, now, &mut mutation_li)
        .await?
    } else {
      let ctx = HashViewCtx {
        view: &view,
        key,
        meta: &meta,
        now,
      };
      self
        .hdel_external(&ctx, &requested, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `HINCRBY`: adds a signed integer to one field.
  pub async fn hincrby(&self, key: &[u8], field: &[u8], delta: i64) -> Result<i64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    if meta.as_ref().is_some_and(ValkeyMeta::owns_external_rows) {
      self.share_meta(key, &mut mutation_li);
    }
    let now = self.now_ms(&view);
    let next = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: delta.to_string().into_bytes(),
        }];
        self
          .hash_store(key, None, field_li, 0, &mut mutation_li)
          .await?;
        delta
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let next = match live.iter_mut().find(|item| item.field.as_slice() == field) {
          Some(item) => {
            let next = parse_i64(&item.value)?
              .checked_add(delta)
              .ok_or(Error::Overflow)?;
            item.value = next.to_string().into_bytes();
            next
          }
          None => {
            live.push(HashField {
              expire_at_ms: 0,
              field: field.to_vec(),
              value: delta.to_string().into_bytes(),
            });
            delta
          }
        };
        self
          .hash_store(key, Some(meta), live, meta.expire_at_ms, &mut mutation_li)
          .await?;
        next
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hincr_external(&ctx, field, delta, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(next)
  }

  /// `HINCRBYFLOAT`: adds a finite float to one field.
  pub async fn hincrbyfloat(&self, key: &[u8], field: &[u8], delta: f64) -> Result<f64> {
    if !delta.is_finite() {
      return Err(Error::BadFloat);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    if meta.as_ref().is_some_and(ValkeyMeta::owns_external_rows) {
      self.share_meta(key, &mut mutation_li);
    }
    let now = self.now_ms(&view);
    let next = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: format_float(delta).into_bytes(),
        }];
        self
          .hash_store(key, None, field_li, 0, &mut mutation_li)
          .await?;
        delta
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let next = match live.iter_mut().find(|item| item.field.as_slice() == field) {
          Some(item) => {
            let next = parse_f64(&item.value)? + delta;
            if !next.is_finite() {
              return Err(Error::Overflow);
            }
            item.value = format_float(next).into_bytes();
            next
          }
          None => {
            live.push(HashField {
              expire_at_ms: 0,
              field: field.to_vec(),
              value: format_float(delta).into_bytes(),
            });
            delta
          }
        };
        self
          .hash_store(key, Some(meta), live, meta.expire_at_ms, &mut mutation_li)
          .await?;
        next
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hincr_float_external(&ctx, field, delta, &mut mutation_li)
          .await?
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(normalize_zero(next))
  }

  /// `HEXISTS`: whether one field is live.
  pub async fn hexists(&self, key: &[u8], field: &[u8]) -> Result<bool> {
    Ok(self.hget(key, field).await?.is_some())
  }

  /// `HLEN`: number of live fields.
  pub async fn hlen(&self, key: &[u8]) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let now = self.now_ms(&view);
    let cnt = if hash_is_inline(&meta) {
      let live = self
        .hash_inline_read(key, &meta, now, &mut mutation_li)
        .await?;
      u64::try_from(live.len()).map_err(|_| Error::TooLarge)?
    } else if hash_has_ttl(&meta) {
      // The counters include every stored row; only the bounded expired index
      // prefix has to be read to discard fields whose deadline already passed.
      let total = self.hash_counter_total(&view, meta.version).await?;
      let expired = self.hash_expired_cnt(&view, meta.version, now).await?;
      let live = total.saturating_sub(expired);
      if live == 0 {
        self.push_drop(key, &meta, &mut mutation_li)?;
      }
      live
    } else {
      self.hash_counter_total(&view, meta.version).await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `HKEYS`: every live field name.
  pub async fn hkeys(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let live = self.hash_read_live(key).await?;
    Ok(live.into_iter().map(|field| field.field).collect())
  }

  /// `HVALS`: every live field value.
  pub async fn hvals(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let live = self.hash_read_live(key).await?;
    Ok(live.into_iter().map(|field| field.value).collect())
  }

  /// `HGETALL`: every live field/value pair.
  pub async fn hgetall(&self, key: &[u8]) -> Result<Vec<KeyValue>> {
    let live = self.hash_read_live(key).await?;
    Ok(
      live
        .into_iter()
        .map(|field| (field.field, field.value))
        .collect(),
    )
  }

  async fn hash_read_live(&self, key: &[u8]) -> Result<Vec<HashField>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let now = self.now_ms(&view);
    let live = self
      .hash_all_live(&view, key, &meta, now, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(live)
  }

  async fn hset_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    pair_li: &[KeyValue],
    idx_li: &[usize],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let field_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &field_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut cnt = 0_u64;
    for (position, idx) in idx_li.iter().enumerate() {
      let (field, value) = &pair_li[*idx];
      match row_li.get(position).and_then(Option::as_ref) {
        Some((expire, _)) => {
          // `HSET` overwrites the value and clears any field-level TTL.
          if *expire > 0 {
            self.push_index_delete(ctx.meta.version, *expire, field, mutation_li);
          }
          self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
          if !hash_live(*expire, ctx.now) {
            cnt += 1;
          }
        }
        None => {
          self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
          *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
          cnt += 1;
        }
      }
    }
    if !delta_by_slot.is_empty() {
      self
        .hash_counter_update(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
    }
    Ok(cnt)
  }

  async fn hsetnx_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    value: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<bool> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    match row {
      Some((expire, _)) if hash_live(expire, ctx.now) => Ok(false),
      Some((expire, _)) => {
        if expire > 0 {
          self.push_index_delete(ctx.meta.version, expire, field, mutation_li);
        }
        self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
        Ok(true)
      }
      None => {
        self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
        let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        self
          .hash_counter_update(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
          .await?;
        Ok(true)
      }
    }
  }

  async fn hdel_inline(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    requested: &HashSet<&[u8]>,
    now: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (mut live, changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
    let total = live.len();
    live.retain(|field| !requested.contains(field.field.as_slice()));
    let cnt = u64::try_from(total - live.len()).map_err(|_| Error::TooLarge)?;
    if cnt > 0 || changed {
      self
        .hash_store(key, Some(meta), live, meta.expire_at_ms, mutation_li)
        .await?;
    }
    Ok(cnt)
  }

  /// Deletes only the requested field rows, never sweeping the whole hash.
  ///
  /// Rows whose deadline already passed are removed as well, but only live
  /// fields count toward the reply; every removed row also removes its expiry
  /// index entry and decrements the owning counter shard.
  async fn hdel_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    requested: &HashSet<&[u8]>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let field_li: Vec<Vec<u8>> = requested.iter().map(|field| field.to_vec()).collect();
    let row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &field_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut cnt = 0_u64;
    for (field, row) in field_li.iter().zip(row_li) {
      let Some((expire, _)) = row else {
        continue;
      };
      self.push_row_cleanup(ctx.meta.version, expire, field, mutation_li);
      *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
      if hash_live(expire, ctx.now) {
        cnt += 1;
      }
    }
    if !delta_by_slot.is_empty() {
      self
        .hash_counter_update(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
    }
    Ok(cnt)
  }

  async fn hincr_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    delta: i64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<i64> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    match row {
      Some((expire, value)) if hash_live(expire, ctx.now) => {
        let next = parse_i64(&value)?
          .checked_add(delta)
          .ok_or(Error::Overflow)?;
        self.hash_put_row(
          ctx.meta.version,
          field,
          expire,
          next.to_string().as_bytes(),
          mutation_li,
        );
        Ok(next)
      }
      Some((expire, _)) => {
        if expire > 0 {
          self.push_index_delete(ctx.meta.version, expire, field, mutation_li);
        }
        self.hash_put_row(
          ctx.meta.version,
          field,
          0,
          delta.to_string().as_bytes(),
          mutation_li,
        );
        Ok(delta)
      }
      None => {
        self.hash_put_row(
          ctx.meta.version,
          field,
          0,
          delta.to_string().as_bytes(),
          mutation_li,
        );
        let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        self
          .hash_counter_update(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
          .await?;
        Ok(delta)
      }
    }
  }

  async fn hincr_float_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    delta: f64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<f64> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    match row {
      Some((expire, value)) if hash_live(expire, ctx.now) => {
        let next = parse_f64(&value)? + delta;
        if !next.is_finite() {
          return Err(Error::Overflow);
        }
        self.hash_put_row(
          ctx.meta.version,
          field,
          expire,
          format_float(next).as_bytes(),
          mutation_li,
        );
        Ok(normalize_zero(next))
      }
      Some((expire, _)) => {
        if expire > 0 {
          self.push_index_delete(ctx.meta.version, expire, field, mutation_li);
        }
        self.hash_put_row(
          ctx.meta.version,
          field,
          0,
          format_float(delta).as_bytes(),
          mutation_li,
        );
        Ok(normalize_zero(delta))
      }
      None => {
        self.hash_put_row(
          ctx.meta.version,
          field,
          0,
          format_float(delta).as_bytes(),
          mutation_li,
        );
        let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        self
          .hash_counter_update(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
          .await?;
        Ok(normalize_zero(delta))
      }
    }
  }

  pub(crate) fn push_row_delete(
    &self,
    version: u64,
    field: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let key = self.hash_field_key_of(version, field);
    mutation_li.push(MutationEntry::delete(&key));
  }
}

/// Maps negative zero onto positive zero so no caller observes `-0.0`.
fn normalize_zero(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}
