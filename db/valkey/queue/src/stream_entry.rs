//! Ordered stream append, range, delete, trim, set-id and info commands.

use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    AddId, CONSUMER_INACTIVE_NONE, ConsumerInfo, GroupInfo, IdBound, StreamEntry, StreamId,
    StreamInfo, StreamState, TrimBy, TrimCfg, XAddCfg, check_count, unique_id_li,
  },
  stream_key::{bound_high, bound_low, entry_key},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XADD`: appends one entry and returns its identifier.
  ///
  /// `NOMKSTREAM` leaves a missing key alone. Trimming runs inside the same
  /// transaction after the append and only ever touches one bounded window of
  /// oldest rows.
  pub async fn xadd(
    &self,
    key: &[u8],
    id: AddId,
    field_li: &[Vec<u8>],
    cfg: &XAddCfg,
  ) -> Result<Option<StreamId>> {
    if field_li.is_empty() || field_li.len() % 2 != 0 {
      return Err(Error::BadOption);
    }
    if field_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      if cfg.nomkstream {
        self.store.finish_txn(txn, mutation_li).await?;
        return Ok(None);
      }
      let version = self.alloc_version(&ctx, None).await?;
      let mut fresh = self.stream_new_meta(version);
      let id = resolve_add_id(id, StreamState::new().last_id, self.now_ms(&ctx.view()))?;
      let added = append_entry(self, &mut ctx, &mut fresh, id, field_li, cfg).await?;
      finish_add(self, &mut fresh, id)?;
      self.store.push_meta(key, &fresh, ctx.mutation_li)?;
      self.store.finish_txn(txn, mutation_li).await?;
      if added > 0 {
        self.dispatch_key_all(key)?;
      }
      return Ok(Some(id));
    };
    let state = self.stream_state(&meta)?;
    let id = resolve_add_id(id, state.last_id, self.now_ms(&ctx.view()))?;
    let added = append_entry(self, &mut ctx, &mut meta, id, field_li, cfg).await?;
    finish_add(self, &mut meta, id)?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    if added > 0 {
      self.dispatch_key_all(key)?;
    }
    Ok(Some(id))
  }

  /// `XLEN`: number of live entries.
  pub async fn xlen(&self, key: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.stream_load_meta(&mut ctx, key).await?;
    let len = match &meta {
      Some(meta) => u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?,
      None => 0,
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `XRANGE`: entries inside one inclusive or exclusive identifier range.
  pub async fn xrange(
    &self,
    key: &[u8],
    start: IdBound,
    end: IdBound,
    count: Option<usize>,
  ) -> Result<Vec<StreamEntry>> {
    self.stream_range(key, start, end, count, false).await
  }

  /// `XREVRANGE`: entries inside one range in descending order.
  pub async fn xrevrange(
    &self,
    key: &[u8],
    start: IdBound,
    end: IdBound,
    count: Option<usize>,
  ) -> Result<Vec<StreamEntry>> {
    self.stream_range(key, end, start, count, true).await
  }

  /// `XDEL`: removes entries and returns the removed count.
  pub async fn xdel(&self, key: &[u8], id_li: &[StreamId]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let unique_id_li = unique_id_li(id_li);
    let key_li: Vec<Vec<u8>> = unique_id_li
      .iter()
      .map(|id| entry_key(self.tenant_id(), self.phys_db(), meta.version, *id))
      .collect();
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    let mut state = self.stream_state(&meta)?;
    let mut removed = 0_u64;
    for (id, value) in unique_id_li.into_iter().zip(value_li) {
      if value.is_none() {
        continue;
      }
      self.stream_delete_entry(&mut ctx, meta.version, id);
      if state.max_deleted_id < id {
        state.max_deleted_id = id;
      }
      removed = removed.saturating_add(1);
    }
    if removed > 0 {
      meta.exact_len = meta
        .exact_len
        .saturating_sub(i64::try_from(removed).unwrap_or(i64::MAX));
      self.stream_set_state(&mut meta, &state);
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `XTRIM`: trims one stream under a bounded work window.
  pub async fn xtrim(&self, key: &[u8], cfg: &TrimCfg) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let outcome = self.stream_trim(&mut ctx, &mut meta, cfg).await?;
    if outcome.removed > 0 {
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(outcome.removed)
  }

  /// `XSETID`: overrides the last generated identifier and its counters.
  pub async fn xsetid(
    &self,
    key: &[u8],
    id: StreamId,
    entries_added: Option<u64>,
    max_deleted_id: Option<StreamId>,
  ) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    if let Some(last) = self.stream_last_entry(&mut ctx, meta.version).await?
      && id < last.id
    {
      return Err(Error::InvalidId);
    }
    let mut state = self.stream_state(&meta)?;
    state.last_id = id;
    if let Some(entries_added) = entries_added {
      state.entries_added = entries_added;
    }
    if let Some(max_deleted_id) = max_deleted_id {
      state.max_deleted_id = max_deleted_id;
    }
    self.stream_set_state(&mut meta, &state);
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// `XINFO STREAM`: metadata, tail state and live boundary entries.
  pub async fn xinfo_stream(&self, key: &[u8]) -> Result<StreamInfo> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let state = self.stream_state(&meta)?;
    let first = self.stream_first_entry(&mut ctx, meta.version).await?;
    let last = self.stream_last_entry(&mut ctx, meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(StreamInfo {
      len: u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?,
      first,
      last,
      last_id: state.last_id,
      max_deleted_id: state.max_deleted_id,
      entries_added: state.entries_added,
      group_cnt: state.group_cnt,
    })
  }

  /// `XINFO GROUPS`: every consumer group of one stream.
  pub async fn xinfo_groups(&self, key: &[u8]) -> Result<Vec<GroupInfo>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let state = self.stream_state(&meta)?;
    let group_li = self.group_scan(&mut ctx, meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(
      group_li
        .into_iter()
        .map(|(name, group)| GroupInfo {
          name,
          consumer_cnt: group.consumer_cnt,
          pending: group.pel_cnt,
          last_delivered_id: group.last_id,
          entries_read: group.entries_read,
          lag: group_lag(group.entries_read, state.entries_added),
        })
        .collect(),
    )
  }

  /// `XINFO CONSUMERS`: every consumer of one group.
  pub async fn xinfo_consumers(&self, key: &[u8], group: &[u8]) -> Result<Vec<ConsumerInfo>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let consumer_li = self
      .consumer_scan(&mut ctx, group_meta.version, group)
      .await?;
    let now = self.store.now_ms(&ctx.view());
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(
      consumer_li
        .into_iter()
        .map(|(name, consumer)| ConsumerInfo {
          name,
          pending: consumer.pel_cnt,
          idle_ms: now.saturating_sub(consumer.seen_ms),
          inactive_ms: if consumer.active_ms == CONSUMER_INACTIVE_NONE {
            CONSUMER_INACTIVE_NONE
          } else {
            now.saturating_sub(consumer.active_ms)
          },
        })
        .collect(),
    )
  }

  async fn stream_range(
    &self,
    key: &[u8],
    low: IdBound,
    high: IdBound,
    count: Option<usize>,
    reverse: bool,
  ) -> Result<Vec<StreamEntry>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let count = check_count(count, self.cfg.max_item_cnt)?;
    let begin = bound_low(self.tenant_id(), self.phys_db(), meta.version, low);
    let end = bound_high(self.tenant_id(), self.phys_db(), meta.version, high);
    let entry_li = if begin >= end {
      Vec::new()
    } else {
      self
        .stream_entry_list(&mut ctx, meta.version, &(begin, end), count, reverse)
        .await?
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(entry_li)
  }
}

/// Validates one `XADD` identifier against the current tail.
fn resolve_add_id(add: AddId, last: StreamId, now_ms: u64) -> Result<StreamId> {
  match add {
    AddId::Auto => {
      let ms = now_ms.max(last.ms);
      let seq = if ms == last.ms {
        last.seq.checked_add(1).ok_or(Error::InvalidId)?
      } else {
        0
      };
      Ok(StreamId::new(ms, seq))
    }
    AddId::AutoSeq(ms) => {
      if ms < last.ms {
        return Err(Error::InvalidId);
      }
      let seq = if ms == last.ms {
        last.seq.checked_add(1).ok_or(Error::InvalidId)?
      } else {
        0
      };
      Ok(StreamId::new(ms, seq))
    }
    AddId::Explicit(id) => {
      if id == StreamId::ZERO || id <= last {
        return Err(Error::InvalidId);
      }
      Ok(id)
    }
  }
}

/// Appends one entry and applies the optional trimming request.
async fn append_entry<B: KvClient + 'static, W: RemoteWake>(
  queue: &ValkeyQueue<B, W>,
  ctx: &mut TxnCtx<'_, B>,
  meta: &mut ValkeyMeta,
  id: StreamId,
  field_li: &[Vec<u8>],
  cfg: &XAddCfg,
) -> Result<u64> {
  let skip_entry =
    matches!(cfg.trim, Some(trim) if !trim.approx && matches!(trim.by, TrimBy::MaxLen(0)));
  let added = if skip_entry {
    // An exact `MAXLEN 0` never stores the row, but it still counts as the
    // newest deleted identifier, exactly like `MINID <future>`.
    let mut state = queue.stream_state(meta)?;
    if state.max_deleted_id < id {
      state.max_deleted_id = id;
    }
    queue.stream_set_state(meta, &state);
    0
  } else {
    queue.stream_add_entry(ctx, meta.version, id, field_li)?;
    meta.exact_len = meta.exact_len.saturating_add(1);
    1
  };
  if let Some(trim) = &cfg.trim {
    let outcome = queue.stream_trim(ctx, meta, trim).await?;
    let drop_new = match trim.by {
      TrimBy::MinId(min) => id < min,
      TrimBy::MaxLen(max) => max == 0,
    };
    if added == 1 && drop_new && !outcome.exhausted {
      // The snapshot trim cannot see the row added by this transaction, so
      // drop it explicitly when the criterion rejects its own identifier. An
      // exhausted work window means older rows still wait for a later trim, so
      // deleting the newest row here would bypass the caller's `LIMIT`.
      queue.stream_delete_entry(ctx, meta.version, id);
      meta.exact_len = meta.exact_len.saturating_sub(1);
      let mut state = queue.stream_state(meta)?;
      if state.max_deleted_id < id {
        state.max_deleted_id = id;
      }
      queue.stream_set_state(meta, &state);
      return Ok(0);
    }
  }
  Ok(added)
}

/// Records one appended identifier while keeping trimming side effects.
fn finish_add<B: KvClient + 'static, W: RemoteWake>(
  queue: &ValkeyQueue<B, W>,
  meta: &mut ValkeyMeta,
  id: StreamId,
) -> Result<()> {
  let mut state = queue.stream_state(meta)?;
  state.last_id = id;
  state.entries_added = state.entries_added.saturating_add(1);
  queue.stream_set_state(meta, &state);
  Ok(())
}

fn group_lag(entries_read: i64, entries_added: u64) -> u64 {
  if entries_read < 0 {
    return 0;
  }
  entries_added.saturating_sub(entries_read as u64)
}
