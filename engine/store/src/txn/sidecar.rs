//! Exact ownership of Tier-2 sidecar rows written through a SQL transaction.
//!
//! GIN posting rows and any other sidecar rows owned by a SQL transaction share
//! the user transaction's atomicity. The transaction registry names the physical
//! sidecar prefixes it writes; commit compares each touched physical key with
//! the committed snapshot once, writes its durable owner record in the same
//! transaction, and emits one exact object transition per key.
//!
//! Newly created prefixes carry a zero-baseline calibration marker written by
//! the creation transaction. Legacy prefixes missing that marker are calibrated
//! outside user commit by bounded background shards: every marker read, shard
//! scan and owner record write of one calibration transaction reads the same
//! `start_ts` snapshot. The user commit path never scans a whole sidecar prefix.

use std::{mem::take, time::Instant};

use anydb_base::{KeyRange, next_key};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use hipstr::LocalHipStr;

use super::{SidecarFilter, SqlTxn};
use crate::{
  error::{Error, Result},
  txn::types::{MutationOverlay, UsageDelta, UsageHolder, UsageObject},
  usage::{
    USAGE_SIDECAR_MARKER_VALUE, decode_usage_owner, encode_usage_owner, is_gin_sidecar_key,
    is_hnsw_sidecar_key, sidecar_object_byte, usage_owner_key, usage_sidecar_marker_key,
  },
};

/// Maximum sidecar keys calibrated by one background shard transaction.
pub const SIDECAR_CALIBRATION_SHARD_MAX: u32 = 1_024;

/// One physical sidecar key and its encoded value.
type SidecarPair = (Vec<u8>, Vec<u8>);

/// Predicate selecting one sidecar family's keys under a prefix.
type SidecarKeyMatch = fn(&[u8], &[u8]) -> bool;

impl<B: KvClient> SqlTxn<B> {
  /// Registers one physical sidecar key prefix for commit-time object owner accounting.
  pub fn track_sidecar_prefix(&mut self, prefix: &[u8]) {
    self.track_sidecar_filtered_prefix(prefix, SidecarFilter::All);
  }

  /// Registers a GIN index prefix, admitting only actual GIN sidecar rows and
  /// excluding the regular secondary-index entries under the same prefix.
  pub fn track_gin_sidecar_prefix(&mut self, prefix: &[u8]) {
    self.track_sidecar_filtered_prefix(prefix, SidecarFilter::Gin);
  }

  fn track_sidecar_filtered_prefix(&mut self, prefix: &[u8], filter: SidecarFilter) {
    if prefix.is_empty() || self.sidecar_prefix_li.iter().any(|item| item.0 == prefix) {
      return;
    }
    self.sidecar_prefix_li.push((prefix.to_vec(), filter));
  }

  /// Records the zero-baseline calibration marker of a newly created sidecar
  /// prefix inside the creation transaction.
  ///
  /// The prefix is born calibrated with no legacy rows, so the first DML commit
  /// only accounts the keys it touches instead of scanning the prefix.
  pub fn mark_sidecar_prefix(&mut self, prefix: &[u8]) -> Result<()> {
    if prefix.is_empty() {
      return Ok(());
    }
    self.put(
      &usage_sidecar_marker_key(prefix),
      &USAGE_SIDECAR_MARKER_VALUE,
    )
  }

  /// Preserves sidecar values handed to a pipelined flush chunk.
  pub(super) fn note_flushed_sidecar_overlay(&mut self, overlay: &MutationOverlay) {
    if self.sidecar_prefix_li.is_empty() {
      return;
    }
    for (key, stack) in overlay {
      if !Self::is_sidecar_key(&self.sidecar_prefix_li, key.as_slice()) {
        continue;
      }
      let value = stack.last().and_then(|entry| entry.value.clone());
      self
        .sidecar_flushed_after
        .insert(key.as_slice().to_vec(), value);
    }
  }

  /// Whether `key` lives under one registered Tier-2 sidecar prefix.
  fn is_sidecar_key(tracked: &[(Vec<u8>, SidecarFilter)], key: &[u8]) -> bool {
    tracked.iter().any(|(prefix, filter)| match filter {
      SidecarFilter::All => key.starts_with(prefix),
      SidecarFilter::Gin => is_gin_sidecar_key(prefix, key),
    })
  }

  /// Writes durable owner records and exact object transitions for every sidecar
  /// row this transaction touched, in the same transaction.
  ///
  /// The commit path is strictly keyset-bounded: it never scans a prefix and
  /// reads only the owner records of the touched keys at the transaction's
  /// `start_ts`, matching the snapshot its writes commit against.
  pub(super) async fn finalize_sidecar_usage(&mut self) -> Result<()> {
    if self.sidecar_prefix_li.is_empty() {
      return Ok(());
    }
    let tracked = take(&mut self.sidecar_prefix_li);
    let mut after_map = take(&mut self.sidecar_flushed_after);
    if let Some(state) = self.write_ref() {
      for (key, stack) in &state.overlay {
        if !Self::is_sidecar_key(&tracked, key.as_slice()) {
          continue;
        }
        let Some(last) = stack.last() else {
          continue;
        };
        after_map.insert(key.as_slice().to_vec(), last.value.clone());
      }
    }
    after_map.retain(|key, _| Self::is_sidecar_key(&tracked, key));
    if after_map.is_empty() {
      return Ok(());
    }

    let start_ts = self.start_ts();
    let key_li: Vec<Vec<u8>> = after_map.keys().cloned().collect();
    let owner_key_li: Vec<Vec<u8>> = key_li.iter().map(|key| usage_owner_key(key)).collect();
    let owner_raw_li = self
      .snapshot_batch_get(&owner_key_li, start_ts, ReadMode::Leader)
      .await?;
    let mut object_li = Vec::with_capacity(key_li.len());
    for (position, (key, value_opt)) in after_map.iter().enumerate() {
      let before = match owner_raw_li.get(position).and_then(Option::as_deref) {
        Some(raw) => {
          Some(decode_usage_owner(raw).ok_or(Error::CorruptRow("malformed sidecar owner record"))?)
        }
        None => None,
      };
      let after = value_opt.as_ref().map(|value| UsageHolder {
        owner: before.map_or(self.owner, |holder| holder.owner),
        byte: sidecar_object_byte(key, value),
      });
      if before == after {
        continue;
      }
      let owner_key = &owner_key_li[position];
      match after {
        Some(holder) => self.put(owner_key, &encode_usage_owner(holder.owner, holder.byte))?,
        None => self.delete(owner_key)?,
      }
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after,
      });
    }
    if !object_li.is_empty() {
      self.record_usage(UsageDelta { object_li });
    }
    Ok(())
  }

  /// Calibrates one bounded shard of a legacy sidecar prefix after `after`.
  ///
  /// Scans and reads owner records at this transaction's `start_ts` and writes
  /// the owner records it assigns in the same transaction. Returns the next
  /// cursor while more rows remain, or `None` after recording the calibration
  /// marker on the last shard.
  pub async fn calibrate_sidecar_prefix_shard(
    &mut self,
    prefix: &[u8],
    after: Option<&[u8]>,
  ) -> Result<Option<Vec<u8>>> {
    self
      .calibrate_sidecar_shard(prefix, |prefix, key| key.starts_with(prefix), after)
      .await
  }

  /// GIN-family variant of [`Self::calibrate_sidecar_prefix_shard`].
  pub async fn calibrate_gin_sidecar_prefix_shard(
    &mut self,
    prefix: &[u8],
    after: Option<&[u8]>,
  ) -> Result<Option<Vec<u8>>> {
    self
      .calibrate_sidecar_shard(prefix, is_gin_sidecar_key, after)
      .await
  }

  /// HNSW-family variant of [`Self::calibrate_sidecar_prefix_shard`].
  pub async fn calibrate_hnsw_sidecar_prefix_shard(
    &mut self,
    prefix: &[u8],
    after: Option<&[u8]>,
  ) -> Result<Option<Vec<u8>>> {
    self
      .calibrate_sidecar_shard(prefix, is_hnsw_sidecar_key, after)
      .await
  }

  async fn calibrate_sidecar_shard(
    &mut self,
    prefix: &[u8],
    matches: SidecarKeyMatch,
    after: Option<&[u8]>,
  ) -> Result<Option<Vec<u8>>> {
    if prefix.is_empty() {
      return Ok(None);
    }
    self.guard()?;
    let start_ts = self.start_ts();
    let (mut begin, end) = KeyRange::prefix_range(prefix).to_kv_bounds();
    if let Some(after) = after {
      let cursor = next_key(after);
      if cursor.as_slice() > begin.as_slice() {
        begin = cursor;
      }
    }
    let page = if !end.is_empty() && begin >= end {
      Vec::new()
    } else {
      self
        .backend
        .scan(ScanReq {
          begin: begin.clone(),
          end: end.clone(),
          limit: SIDECAR_CALIBRATION_SHARD_MAX,
          ts: start_ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: false,
          request_source: LocalHipStr::from("internal_usage"),
          budget: self.budget,
          now: Instant::now(),
        })
        .await?
    };
    let page_full = page.len() >= SIDECAR_CALIBRATION_SHARD_MAX as usize;
    let next_cursor = if page_full {
      page.last().map(|(key, _)| key.clone()).filter(|next| {
        let next = next.as_slice();
        (end.is_empty() || next < end.as_slice()) && next > begin.as_slice()
      })
    } else {
      None
    };
    let sidecar_li: Vec<SidecarPair> = page
      .into_iter()
      .filter(|(key, _)| matches(prefix, key))
      .collect();
    if !sidecar_li.is_empty() {
      self.assign_sidecar_owner_li(&sidecar_li, start_ts).await?;
    }
    if next_cursor.is_none() {
      self.put(
        &usage_sidecar_marker_key(prefix),
        &USAGE_SIDECAR_MARKER_VALUE,
      )?;
    }
    Ok(next_cursor)
  }

  /// Writes missing owner records of one calibration shard at `start_ts`.
  async fn assign_sidecar_owner_li(
    &mut self,
    sidecar_li: &[SidecarPair],
    start_ts: u64,
  ) -> Result<()> {
    let owner_key_li: Vec<Vec<u8>> = sidecar_li
      .iter()
      .map(|(key, _)| usage_owner_key(key))
      .collect();
    let owner_raw_li = self
      .snapshot_batch_get(&owner_key_li, start_ts, ReadMode::Leader)
      .await?;
    let mut object_li = Vec::with_capacity(sidecar_li.len());
    for (position, (key, value)) in sidecar_li.iter().enumerate() {
      let before = match owner_raw_li.get(position).and_then(Option::as_deref) {
        Some(raw) => {
          Some(decode_usage_owner(raw).ok_or(Error::CorruptRow("malformed sidecar owner record"))?)
        }
        None => None,
      };
      let after = UsageHolder {
        owner: before.map_or(self.owner, |holder| holder.owner),
        byte: sidecar_object_byte(key, value),
      };
      if before == Some(after) {
        continue;
      }
      self.put(
        &owner_key_li[position],
        &encode_usage_owner(after.owner, after.byte),
      )?;
      object_li.push(UsageObject {
        key: key.clone(),
        before,
        after: Some(after),
      });
    }
    if !object_li.is_empty() {
      self.record_usage(UsageDelta { object_li });
    }
    Ok(())
  }
}
