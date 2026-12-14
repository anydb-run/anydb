//! Stream metadata and entry row access, range scans and bounded trimming.
//!
//! Every stream mutation runs inside one optimistic transaction that first
//! reads the metadata row, so two writers of the same stream conflict instead
//! of losing an append. Entry rows are never rewritten; trimming and deletion
//! only append row deletes, which keeps every command's write set proportional
//! to the work it actually performed.

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{ByteRange, ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  chunk::{decode_chunk, encode_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{GroupMeta, PendingMeta, StreamEntry, StreamId, StreamState, TrimBy, TrimCfg},
  stream_group_store::pending_owner_version,
  stream_key::{entry_high, entry_key, entry_low, group_meta_key, id_of_pending_key, pel_range},
};

/// Largest number of entry rows one trimming call may delete.
pub(crate) const STREAM_TRIM_WORK_MAX: usize = 1 << 14;
/// Rows read by one page of an unbounded row sweep.
pub(crate) const STREAM_SWEEP_PAGE: u32 = 1_024;
/// Rows read by the first pending-edge probe.
const PEL_EDGE_PROBE_PAGE: u32 = 8;
/// [`STREAM_SWEEP_PAGE`] as a native-width count.
pub(crate) const STREAM_SWEEP_PAGE_USIZE: usize = STREAM_SWEEP_PAGE as usize;

/// Outcome of one bounded trimming call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TrimOutcome {
  /// Number of entries removed.
  pub removed: u64,
  /// Whether the work window was fully spent before the criterion was met.
  pub exhausted: bool,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Loads one stream metadata row and drops it when it already expired.
  pub(crate) async fn stream_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    self.drop_expired(ctx, &expired_li).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      stream_check(meta)?;
    }
    Ok(meta)
  }

  /// Decodes the stream extension of one metadata row.
  pub(crate) fn stream_state(&self, meta: &ValkeyMeta) -> Result<StreamState> {
    StreamState::decode(&meta.ext_header)
  }

  /// Writes the stream extension back into one metadata row.
  pub(crate) fn stream_set_state(&self, meta: &mut ValkeyMeta, state: &StreamState) {
    meta.ext_header.clear();
    meta.ext_header.extend_from_slice(&state.encode());
  }

  /// Creates one metadata row for an empty stream.
  pub(crate) fn stream_new_meta(&self, version: u64) -> ValkeyMeta {
    let mut meta = ValkeyMeta::new(ValkeyType::Stream, version);
    meta.ext_header = StreamState::new().encode().to_vec();
    meta
  }

  /// Reads one half-open entry range in stream or reverse order.
  pub(crate) async fn stream_entry_list(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    range: &ByteRange,
    count: usize,
    reverse: bool,
  ) -> Result<Vec<StreamEntry>> {
    let limit = if count == 0 {
      return Ok(Vec::new());
    } else {
      u32::try_from(count).unwrap_or(u32::MAX)
    };
    let (begin, end) = range;
    let pair_li = if reverse {
      self
        .store
        .view_scan_reverse(&ctx.view(), begin, end, limit)
        .await?
    } else {
      self.store.view_scan(&ctx.view(), begin, end, limit).await?
    };
    let prefix_len = entry_low(self.tenant_id(), self.phys_db(), version).len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let payload = key.get(prefix_len..).ok_or(Error::CorruptStream)?;
      let id = StreamId::decode(payload)?;
      out.push(StreamEntry {
        id,
        field_li: decode_chunk(&raw)?,
        deleted: false,
      });
    }
    Ok(out)
  }

  /// Reads one identifier page strictly after `after`.
  ///
  /// A trimmed page is invisible to the transaction snapshot, so the caller
  /// advances the cursor to the last deleted identifier instead of rescanning
  /// rows this command already buffered a delete for.
  async fn stream_id_window_after(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    after: Option<StreamId>,
    count: usize,
  ) -> Result<Vec<StreamId>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let begin = match after {
      Some(id) => match id.succ() {
        Some(next) => entry_key(self.tenant_id(), self.phys_db(), version, next),
        None => return Ok(Vec::new()),
      },
      None => entry_low(self.tenant_id(), self.phys_db(), version),
    };
    let end = entry_high(self.tenant_id(), self.phys_db(), version);
    if begin >= end {
      return Ok(Vec::new());
    }
    let limit = u32::try_from(count).unwrap_or(u32::MAX);
    let pair_li = self
      .store
      .view_scan(&ctx.view(), &begin, &end, limit)
      .await?;
    let prefix_len = entry_low(self.tenant_id(), self.phys_db(), version).len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let id = StreamId::decode(key.get(prefix_len..).ok_or(Error::CorruptStream)?)?;
      out.push(id);
    }
    Ok(out)
  }

  /// Reads entries after one identifier in ascending order.
  pub(crate) async fn stream_read_after(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    after: StreamId,
    count: usize,
  ) -> Result<Vec<StreamEntry>> {
    let Some(next) = after.succ() else {
      return Ok(Vec::new());
    };
    let begin = entry_key(self.tenant_id(), self.phys_db(), meta.version, next);
    let end = entry_high(self.tenant_id(), self.phys_db(), meta.version);
    self
      .stream_entry_list(ctx, meta.version, &(begin, end), count, false)
      .await
  }

  /// Reads the oldest live entry.
  pub(crate) async fn stream_first_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Option<StreamEntry>> {
    let begin = entry_low(self.tenant_id(), self.phys_db(), version);
    let end = entry_high(self.tenant_id(), self.phys_db(), version);
    let mut entry_li = self
      .stream_entry_list(ctx, version, &(begin, end), 1, false)
      .await?;
    Ok(entry_li.pop())
  }

  /// Reads the newest live entry.
  pub(crate) async fn stream_last_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Option<StreamEntry>> {
    let begin = entry_low(self.tenant_id(), self.phys_db(), version);
    let end = entry_high(self.tenant_id(), self.phys_db(), version);
    let mut entry_li = self
      .stream_entry_list(ctx, version, &(begin, end), 1, true)
      .await?;
    Ok(entry_li.pop())
  }

  /// Reads a batch of live entries in one `BatchGet`.
  ///
  /// A missing entry becomes `None`, so a pending history reader can report a
  /// deleted identifier as `nil` instead of doing one round trip per id.
  pub(crate) async fn stream_entry_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    id_li: &[StreamId],
  ) -> Result<Vec<Option<StreamEntry>>> {
    if id_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = id_li
      .iter()
      .map(|id| entry_key(self.tenant_id(), self.phys_db(), version, *id))
      .collect();
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    value_li
      .into_iter()
      .zip(id_li)
      .map(|(raw, id)| match raw {
        Some(raw) => Ok(Some(StreamEntry {
          id: *id,
          field_li: decode_chunk(&raw)?,
          deleted: false,
        })),
        None => Ok(None),
      })
      .collect()
  }

  /// Appends one entry row.
  pub(crate) fn stream_add_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    id: StreamId,
    field_li: &[Vec<u8>],
  ) -> Result<()> {
    let key = entry_key(self.tenant_id(), self.phys_db(), version, id);
    let raw = encode_chunk(field_li)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  /// Deletes one entry row.
  pub(crate) fn stream_delete_entry(&self, ctx: &mut TxnCtx<'_, B>, version: u64, id: StreamId) {
    let key = entry_key(self.tenant_id(), self.phys_db(), version, id);
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  /// Trims one stream under the criterion of `cfg`.
  ///
  /// An exact trim keeps scanning pages until the criterion is met, so it can
  /// remove a stream far larger than one work window; only approximate mode
  /// spends the explicit `LIMIT` budget.
  pub(crate) async fn stream_trim(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &mut ValkeyMeta,
    cfg: &TrimCfg,
  ) -> Result<TrimOutcome> {
    let live = u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?;
    let target = match cfg.by {
      TrimBy::MaxLen(max) => Some(live.saturating_sub(max)),
      TrimBy::MinId(_) => None,
    };
    if target == Some(0) {
      return Ok(TrimOutcome {
        removed: 0,
        exhausted: false,
      });
    }
    let mut budget = match (cfg.approx, cfg.limit) {
      (false, None) => usize::MAX,
      (false, Some(_)) => return Err(Error::BadOption),
      (true, limit) => limit.map_or(STREAM_TRIM_WORK_MAX, |limit| {
        limit.min(STREAM_TRIM_WORK_MAX)
      }),
    };
    if budget == 0 {
      return Ok(TrimOutcome {
        removed: 0,
        exhausted: false,
      });
    }
    let mut state = self.stream_state(meta)?;
    let mut removed = 0_u64;
    let mut cursor = None;
    let mut exhausted = false;
    loop {
      let page = budget.min(STREAM_SWEEP_PAGE_USIZE);
      let id_li = self
        .stream_id_window_after(ctx, meta.version, cursor, page)
        .await?;
      if id_li.is_empty() {
        break;
      }
      let page_len = id_li.len();
      let mut removed_page = 0_usize;
      for id in id_li {
        let remove = match cfg.by {
          TrimBy::MaxLen(max) => u64::try_from(meta.exact_len).is_ok_and(|live| live > max),
          TrimBy::MinId(min) => id < min,
        };
        if !remove {
          break;
        }
        self.stream_delete_entry(ctx, meta.version, id);
        meta.exact_len = meta.exact_len.saturating_sub(1);
        if state.max_deleted_id < id {
          state.max_deleted_id = id;
        }
        removed = removed.saturating_add(1);
        removed_page = removed_page.saturating_add(1);
        budget = budget.saturating_sub(1);
        cursor = Some(id);
        if target.is_some_and(|target| removed >= target) {
          self.stream_set_state(meta, &state);
          return Ok(TrimOutcome {
            removed,
            exhausted: false,
          });
        }
        if budget == 0 {
          exhausted = true;
          break;
        }
      }
      if removed_page < page_len || exhausted {
        break;
      }
    }
    self.stream_set_state(meta, &state);
    Ok(TrimOutcome { removed, exhausted })
  }

  /// Reads the smallest or largest live pending identifier of one group.
  ///
  /// A pending row left behind by a deleted consumer is skipped and removed, so
  /// the reported edge always belongs to a consumer that still exists. The first
  /// probe reads only a small window; the sweep widens to one full page only
  /// when the whole window consisted of tombstones, so a healthy summary never
  /// reads thousands of rows.
  pub(crate) async fn stream_pel_edge(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    version: u64,
    group: &[u8],
    reverse: bool,
  ) -> Result<Option<StreamId>> {
    let (begin, end) = pel_range(self.tenant_id(), self.phys_db(), version, group)?;
    let mut forward = begin.clone();
    let mut backward = end.clone();
    let mut limit = PEL_EDGE_PROBE_PAGE;
    let mut swept = false;
    loop {
      let pair_li = if reverse {
        self
          .store
          .view_scan_reverse(&ctx.view(), &begin, &backward, limit)
          .await?
      } else {
        self
          .store
          .view_scan(&ctx.view(), &forward, &end, limit)
          .await?
      };
      let page_len = pair_li.len();
      if page_len == 0 {
        return Ok(None);
      }
      let next_cursor = if reverse {
        pair_li.last().map(|(row_key, _)| row_key.clone())
      } else {
        let mut row_key = pair_li.last().map(|(row_key, _)| row_key.clone());
        if let Some(row_key) = row_key.as_mut() {
          row_key.push(0);
        }
        row_key
      };
      let mut row_li = Vec::with_capacity(page_len);
      let mut owner_li = Vec::with_capacity(page_len);
      for (row_key, raw) in pair_li {
        let pending = PendingMeta::decode(&raw)?;
        owner_li.push(pending.consumer.clone());
        row_li.push((id_of_pending_key(&row_key)?, row_key, pending));
      }
      let version_by_owner = self
        .consumer_version_map(ctx, version, group, &owner_li)
        .await?;
      for (id, row_key, pending) in &row_li {
        if pending_owner_version(&version_by_owner, pending).is_some() {
          return Ok(Some(*id));
        }
        if !swept {
          // The tombstone removal has to conflict with a concurrent `DEL`.
          self.store.share_meta(key, ctx.mutation_li);
          swept = true;
        }
        ctx.mutation_li.push(MutationEntry::delete(row_key));
      }
      if page_len < usize::try_from(limit).map_err(|_| Error::BadCount)? {
        return Ok(None);
      }
      let Some(next_cursor) = next_cursor else {
        return Ok(None);
      };
      if reverse {
        backward = next_cursor;
      } else {
        forward = next_cursor;
      }
      // The probe window was entirely stale, so continue with a full page.
      limit = STREAM_SWEEP_PAGE;
    }
  }

  /// Reads one group metadata row.
  pub(crate) async fn stream_group_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<Option<GroupMeta>> {
    let key = group_meta_key(self.tenant_id(), self.phys_db(), version, group)?;
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(GroupMeta::decode(&raw)?)),
      None => Ok(None),
    }
  }
}

/// Rejects a metadata row that is not a stream.
pub(crate) fn stream_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::Stream {
    return Err(Error::WrongType);
  }
  Ok(())
}
