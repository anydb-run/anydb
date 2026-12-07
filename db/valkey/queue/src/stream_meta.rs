//! Stream metadata and entry row access, range scans and bounded trimming.
//!
//! Every stream mutation runs inside one optimistic transaction that first
//! reads the metadata row, so two writers of the same stream conflict instead
//! of losing an append. Entry rows are never rewritten; trimming and deletion
//! only append row deletes, which keeps every command's write set proportional
//! to the work it actually performed.

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{ByteRange, ValkeyMeta, ValkeyType};

use crate::{
  chunk::{decode_chunk, encode_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{GroupMeta, StreamEntry, StreamId, StreamState, TrimBy, TrimCfg},
  stream_key::{entry_high, entry_key, entry_low, group_meta_key, id_of_pending_key, pel_range},
};

/// Largest number of entry rows one trimming call may delete.
pub(crate) const STREAM_TRIM_WORK_MAX: usize = 1 << 14;
/// Rows read by one page of an unbounded row sweep.
pub(crate) const STREAM_SWEEP_PAGE: u32 = 1_024;

/// Outcome of one bounded trimming call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TrimOutcome {
  /// Number of entries removed.
  pub removed: u64,
  /// Whether the work window was fully spent before the criterion was met.
  pub exhausted: bool,
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
  /// Loads one stream metadata row and drops it when it already expired.
  pub(crate) async fn stream_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(ctx.view, &[key.to_vec()]).await?;
    self.drop_expired(&expired_li, ctx.mutation_li)?;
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

  /// Shares one stream metadata row when a command writes only its sub-keys.
  ///
  /// Concurrent group and pending-list writers still commit together, while a
  /// `DEL` that deletes the metadata row conflicts with every in-flight row
  /// write instead of letting it commit orphan group or pending data.
  pub(crate) fn stream_share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
    let meta_key = self.meta_key_of(key);
    if !mutation_li.iter().any(|entry| entry.key == meta_key) {
      mutation_li.push(MutationEntry::shared_lock(&meta_key));
    }
  }

  /// Reads one half-open entry range in stream or reverse order.
  pub(crate) async fn stream_entry_list(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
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
      self.view_scan_reverse(ctx.view, begin, end, limit).await?
    } else {
      self.view_scan(ctx.view, begin, end, limit).await?
    };
    let prefix_len = entry_low(self.tenant_id, self.db_id, version).len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let payload = key.get(prefix_len..).ok_or(Error::CorruptStream)?;
      let id = StreamId::decode(payload)?;
      out.push(StreamEntry {
        id,
        field_li: decode_chunk(&raw)?,
      });
    }
    Ok(out)
  }

  /// Reads the identifiers of the oldest entries without decoding payloads.
  pub(crate) async fn stream_id_window(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    count: usize,
  ) -> Result<Vec<StreamId>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let begin = entry_low(self.tenant_id, self.db_id, version);
    let end = entry_high(self.tenant_id, self.db_id, version);
    let limit = u32::try_from(count).unwrap_or(u32::MAX);
    let pair_li = self.view_scan(ctx.view, &begin, &end, limit).await?;
    let prefix_len = begin.len();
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
    ctx: &mut TxnCtx<'_, '_, B>,
    meta: &ValkeyMeta,
    after: StreamId,
    count: usize,
  ) -> Result<Vec<StreamEntry>> {
    let Some(next) = after.succ() else {
      return Ok(Vec::new());
    };
    let begin = entry_key(self.tenant_id, self.db_id, meta.version, next);
    let end = entry_high(self.tenant_id, self.db_id, meta.version);
    self
      .stream_entry_list(ctx, meta.version, &(begin, end), count, false)
      .await
  }

  /// Reads the oldest live entry.
  pub(crate) async fn stream_first_entry(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
  ) -> Result<Option<StreamEntry>> {
    let begin = entry_low(self.tenant_id, self.db_id, version);
    let end = entry_high(self.tenant_id, self.db_id, version);
    let mut entry_li = self
      .stream_entry_list(ctx, version, &(begin, end), 1, false)
      .await?;
    Ok(entry_li.pop())
  }

  /// Reads the newest live entry.
  pub(crate) async fn stream_last_entry(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
  ) -> Result<Option<StreamEntry>> {
    let begin = entry_low(self.tenant_id, self.db_id, version);
    let end = entry_high(self.tenant_id, self.db_id, version);
    let mut entry_li = self
      .stream_entry_list(ctx, version, &(begin, end), 1, true)
      .await?;
    Ok(entry_li.pop())
  }

  /// Reads one live entry by identifier.
  pub(crate) async fn stream_entry_get(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    id: StreamId,
  ) -> Result<Option<StreamEntry>> {
    let key = entry_key(self.tenant_id, self.db_id, version, id);
    let mut value_li = self.view_get_li(ctx.view, vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(StreamEntry {
        id,
        field_li: decode_chunk(&raw)?,
      })),
      None => Ok(None),
    }
  }

  /// Appends one entry row.
  pub(crate) fn stream_add_entry(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    id: StreamId,
    field_li: &[Vec<u8>],
  ) -> Result<()> {
    let key = entry_key(self.tenant_id, self.db_id, version, id);
    let raw = encode_chunk(field_li)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  /// Deletes one entry row.
  pub(crate) fn stream_delete_entry(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    id: StreamId,
  ) {
    let key = entry_key(self.tenant_id, self.db_id, version, id);
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  /// Trims one stream and reports how much of the work window it spent.
  ///
  /// The scan reads at most one work window of oldest rows, so a trimming
  /// command never turns into an unbounded sweep of a 100M-entry stream.
  pub(crate) async fn stream_trim(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    meta: &mut ValkeyMeta,
    cfg: &TrimCfg,
  ) -> Result<TrimOutcome> {
    let work = trim_work(cfg)?;
    if work == 0 {
      return Ok(TrimOutcome {
        removed: 0,
        exhausted: false,
      });
    }
    let live = u64::try_from(meta.exact_len).unwrap_or(0);
    let take = match cfg.by {
      TrimBy::MaxLen(max) => {
        let need = live.saturating_sub(max);
        usize::try_from(need).unwrap_or(usize::MAX).min(work)
      }
      TrimBy::MinId(_) => work,
    };
    if take == 0 {
      return Ok(TrimOutcome {
        removed: 0,
        exhausted: false,
      });
    }
    let id_li = self.stream_id_window(ctx, meta.version, take).await?;
    let mut state = self.stream_state(meta)?;
    let mut removed = 0_u64;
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
    }
    self.stream_set_state(meta, &state);
    let exhausted = removed == u64::try_from(take).unwrap_or(u64::MAX);
    Ok(TrimOutcome { removed, exhausted })
  }

  /// Reads the smallest or largest pending identifier of one group.
  pub(crate) async fn stream_pel_edge(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
    reverse: bool,
  ) -> Result<Option<StreamId>> {
    let (begin, end) = pel_range(self.tenant_id, self.db_id, version, group)?;
    let pair_li = if reverse {
      self.view_scan_reverse(ctx.view, &begin, &end, 1).await?
    } else {
      self.view_scan(ctx.view, &begin, &end, 1).await?
    };
    match pair_li.first() {
      Some((key, _)) => Ok(Some(id_of_pending_key(key)?)),
      None => Ok(None),
    }
  }

  /// Reads one group metadata row.
  pub(crate) async fn stream_group_get(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<Option<GroupMeta>> {
    let key = group_meta_key(self.tenant_id, self.db_id, version, group)?;
    let mut value_li = self.view_get_li(ctx.view, vec![key]).await?;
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

/// Resolves the bounded work window of one trimming request.
fn trim_work(cfg: &TrimCfg) -> Result<usize> {
  if cfg.approx {
    let limit = match cfg.limit {
      Some(0) | None => STREAM_TRIM_WORK_MAX,
      Some(limit) => limit.min(STREAM_TRIM_WORK_MAX),
    };
    return Ok(limit);
  }
  if cfg.limit.is_some() {
    return Err(Error::BadOption);
  }
  Ok(STREAM_TRIM_WORK_MAX)
}
