//! `XCLAIM` and `XAUTOCLAIM` pending-entry ownership transfer.

use anydb_kv::KvClient;
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    ClaimedEntry, GroupMeta, PendingMeta, StreamEntry, StreamId, XAutoClaimCfg, XAutoClaimOutcome,
    XClaimCfg, add_consumer_delta, unique_id_li,
  },
  stream_group_store::{ConsumerRef, ConsumerSlot, GroupRef, pending_owner_version, shift_count},
  stream_key::{id_of_pending_key, pel_key, pel_range},
  stream_meta::STREAM_SWEEP_PAGE_USIZE,
};

/// Ownership state of the consumer that wrote one group-wide pending row.
#[derive(Debug, Clone, Copy)]
enum OwnerState {
  /// The acting consumer owns the row with its current PEL index version.
  Acting,
  /// Another live consumer owns the row and the recorded version matches.
  Live(u64),
  /// The recorded version belongs to a consumer that was already deleted.
  Tombstone,
}

/// Outcome of claiming one identifier.
enum ClaimOutcome {
  /// Ownership moved and the entry still exists.
  Claimed(ClaimedEntry),
  /// The entry is gone and its pending row was removed.
  Deleted(StreamId),
  /// The idle filter or a missing pending row skipped the identifier.
  Skipped,
}

/// Pending row and entry payload already read for one claim.
struct ClaimRow {
  /// Current pending row, if any.
  pending: Option<PendingMeta>,
  /// Current entry payload, if the entry still exists.
  entry: Option<StreamEntry>,
}

/// Mutable command state shared by every claim of one call.
struct ClaimState<'a, 'b, B: KvClient + 'static> {
  /// Transaction of the running command.
  ctx: &'a mut TxnCtx<'b, B>,
  /// Group row advanced by the command.
  group_meta: &'a mut GroupMeta,
  /// Pending count delta per consumer.
  delta: &'a mut HashMap<Vec<u8>, i64>,
  /// Row of the claiming consumer.
  slot: &'a mut ConsumerSlot,
}

/// Arguments of one ownership transfer.
struct ClaimArg<'a> {
  /// Group data version owning the pending rows.
  group_version: u64,
  /// Liveness of the consumer that wrote the current pending row.
  owner_state: OwnerState,
  /// Command timestamp.
  now_ms: u64,
  /// Group name.
  group: &'a [u8],
  /// Claiming consumer.
  consumer: &'a [u8],
  /// Claimed identifier.
  id: StreamId,
  /// Minimum idle time accepted by the caller.
  min_idle_ms: u64,
  /// New last-delivery time.
  delivery_ms: u64,
  /// Explicit delivery counter.
  retry_count: Option<u64>,
  /// Create a pending row that does not exist yet.
  force: bool,
  /// Return identifiers only.
  justid: bool,
}

/// Classifies the writer of one pending row against the live consumer rows.
fn owner_state_of(
  slot: &ConsumerSlot,
  consumer: &[u8],
  pending: &PendingMeta,
  version_by_owner: &HashMap<Vec<u8>, u64>,
) -> OwnerState {
  if pending.consumer.as_slice() == consumer {
    if slot.created || pending.consumer_version != slot.meta.version {
      return OwnerState::Tombstone;
    }
    return OwnerState::Acting;
  }
  match pending_owner_version(version_by_owner, pending) {
    Some(version) => OwnerState::Live(version),
    None => OwnerState::Tombstone,
  }
}

/// Accumulated state of one claim command.
struct ClaimFinish<'a> {
  /// Stream version owning the group metadata row.
  stream_version: u64,
  /// Group name.
  group: &'a [u8],
  /// Acting consumer.
  consumer: &'a [u8],
  /// Command timestamp.
  now_ms: u64,
  /// Consumer row resolved before the pending writes.
  slot: ConsumerSlot,
  /// Pending count delta per consumer.
  delta: HashMap<Vec<u8>, i64>,
  /// Whether the acting consumer delivered an entry.
  active: bool,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XCLAIM`: transfers pending entries to one consumer.
  pub async fn xclaim(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    id_li: &[StreamId],
    cfg: &XClaimCfg,
  ) -> Result<Vec<ClaimedEntry>> {
    if id_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let delivery_ms = claim_time(cfg, now);
    let id_li = unique_id_li(id_li);
    let pending_li = self
      .pel_li(&mut ctx, group_meta.version, group, &id_li)
      .await?;
    let entry_li = self.stream_entry_li(&mut ctx, meta.version, &id_li).await?;
    let group_ref = GroupRef {
      version: group_meta.version,
      group,
    };
    let mut slot = self
      .consumer_slot(&mut ctx, group_ref, consumer, now, false)
      .await?;
    let owner_li: Vec<Vec<u8>> = pending_li
      .iter()
      .flatten()
      .map(|pending| pending.consumer.clone())
      .filter(|owner| owner.as_slice() != consumer)
      .collect();
    let version_by_owner = self
      .consumer_version_map(&mut ctx, group_meta.version, group, &owner_li)
      .await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut out = Vec::new();
    for ((id, pending), entry) in id_li.into_iter().zip(pending_li).zip(entry_li) {
      let owner_state = pending.as_ref().map_or(OwnerState::Tombstone, |pending| {
        owner_state_of(&slot, consumer, pending, &version_by_owner)
      });
      let arg = ClaimArg {
        group_version: group_meta.version,
        owner_state,
        now_ms: now,
        group,
        consumer,
        id,
        min_idle_ms: cfg.min_idle_ms,
        delivery_ms,
        retry_count: cfg.retry_count,
        force: cfg.force,
        justid: cfg.justid,
      };
      let mut state = ClaimState {
        ctx: &mut ctx,
        group_meta: &mut group_meta,
        delta: &mut delta,
        slot: &mut slot,
      };
      let outcome = self
        .claim_prepared(&mut state, &arg, ClaimRow { pending, entry })
        .await?;
      if let ClaimOutcome::Claimed(entry) = outcome {
        out.push(entry);
      }
    }
    if let Some(last_id) = cfg.last_id
      && last_id > group_meta.last_id
    {
      group_meta.last_id = last_id;
    }
    let active = !out.is_empty();
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group,
          consumer,
          now_ms: now,
          slot,
          delta,
          active,
        },
      )
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `XAUTOCLAIM`: scans the pending list and claims idle entries.
  ///
  /// The cursor advances with the last entry actually examined in scan order.
  /// A batch that stops after `count` claims therefore resumes exactly where it
  /// stopped, so the remaining idle entries of the same page are never skipped.
  pub async fn xautoclaim(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    start: StreamId,
    cfg: &XAutoClaimCfg,
  ) -> Result<XAutoClaimOutcome> {
    if cfg.count == 0 {
      return Err(Error::BadOption);
    }
    if cfg.count > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let group_ref = GroupRef {
      version: group_meta.version,
      group,
    };
    let mut slot = self
      .consumer_slot(&mut ctx, group_ref, consumer, now, false)
      .await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut entry_li = Vec::new();
    let mut deleted_id_li = Vec::new();
    let budget = cfg
      .count
      .saturating_mul(10)
      .max(1)
      .min(self.cfg.max_item_cnt.max(1));
    let (begin, end) = pel_range(self.tenant_id(), self.phys_db(), group_meta.version, group)?;
    let mut cursor = match start {
      StreamId::ZERO => begin,
      id => pel_key(
        self.tenant_id(),
        self.phys_db(),
        group_meta.version,
        group,
        id,
      )?,
    };
    let mut next_start = StreamId::ZERO;
    let mut scanned = 0_usize;
    let mut claimed = 0_usize;
    'scan: while scanned < budget && claimed < cfg.count && cursor < end {
      let limit = u32::try_from((budget - scanned).min(STREAM_SWEEP_PAGE_USIZE))
        .map_err(|_| Error::BadCount)?;
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, limit)
        .await?;
      if pair_li.is_empty() {
        next_start = StreamId::ZERO;
        break;
      }
      let page_len = pair_li.len();
      let last_key = pair_li.last().map(|(key, _)| key.clone());
      let mut row_li: Vec<(StreamId, PendingMeta)> = Vec::with_capacity(page_len);
      for (row_key, raw) in pair_li {
        row_li.push((id_of_pending_key(&row_key)?, PendingMeta::decode(&raw)?));
      }
      let ready_idx_li: Vec<usize> = row_li
        .iter()
        .enumerate()
        .filter(|(_, (_, pending))| now.saturating_sub(pending.delivery_ms) >= cfg.min_idle_ms)
        .map(|(idx, _)| idx)
        .collect();
      let ready_id_li: Vec<StreamId> = ready_idx_li.iter().map(|idx| row_li[*idx].0).collect();
      let entry_page = self
        .stream_entry_li(&mut ctx, meta.version, &ready_id_li)
        .await?;
      let owner_li: Vec<Vec<u8>> = ready_idx_li
        .iter()
        .map(|idx| row_li[*idx].1.consumer.clone())
        .filter(|owner| owner.as_slice() != consumer)
        .collect();
      let version_by_owner = self
        .consumer_version_map(&mut ctx, group_meta.version, group, &owner_li)
        .await?;
      let mut entry_iter = entry_page.into_iter();
      let mut stop = false;
      for (id, pending) in row_li {
        scanned = scanned.saturating_add(1);
        next_start = id.succ().unwrap_or(StreamId::ZERO);
        if now.saturating_sub(pending.delivery_ms) < cfg.min_idle_ms {
          if scanned >= budget {
            stop = true;
            break;
          }
          continue;
        }
        let entry = entry_iter.next().ok_or(Error::CorruptStream)?;
        let owner_state = owner_state_of(&slot, consumer, &pending, &version_by_owner);
        let arg = ClaimArg {
          group_version: group_meta.version,
          owner_state,
          now_ms: now,
          group,
          consumer,
          id,
          min_idle_ms: cfg.min_idle_ms,
          delivery_ms: now,
          retry_count: None,
          force: false,
          justid: cfg.justid,
        };
        let mut state = ClaimState {
          ctx: &mut ctx,
          group_meta: &mut group_meta,
          delta: &mut delta,
          slot: &mut slot,
        };
        let outcome = self
          .claim_prepared(
            &mut state,
            &arg,
            ClaimRow {
              pending: Some(pending),
              entry,
            },
          )
          .await?;
        match outcome {
          ClaimOutcome::Claimed(entry) => {
            entry_li.push(entry);
            claimed = claimed.saturating_add(1);
          }
          ClaimOutcome::Deleted(id) => deleted_id_li.push(id),
          ClaimOutcome::Skipped => {}
        }
        if claimed >= cfg.count || scanned >= budget {
          stop = true;
          break;
        }
      }
      if stop {
        break 'scan;
      }
      if page_len < usize::try_from(limit).map_err(|_| Error::BadCount)? {
        next_start = StreamId::ZERO;
        break;
      }
      let Some(mut last_key) = last_key else {
        break;
      };
      last_key.push(0);
      cursor = last_key;
    }
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group,
          consumer,
          now_ms: now,
          slot,
          delta,
          active: claimed > 0,
        },
      )
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(XAutoClaimOutcome {
      next_start,
      entry_li,
      deleted_id_li,
    })
  }

  /// Applies one ownership transfer from rows already read in batch.
  async fn claim_prepared(
    &self,
    state: &mut ClaimState<'_, '_, B>,
    arg: &ClaimArg<'_>,
    row: ClaimRow,
  ) -> Result<ClaimOutcome> {
    let ClaimState {
      ctx,
      group_meta,
      delta,
      slot,
    } = state;
    let group_ref = GroupRef {
      version: arg.group_version,
      group: arg.group,
    };
    let mut pending = row.pending;
    if pending.is_some() && matches!(arg.owner_state, OwnerState::Tombstone) {
      // The recorded owner consumer was deleted, so the group-wide row is a
      // tombstone: it is logically absent and is removed before the claim.
      self.pel_delete_group(ctx, arg.group_version, arg.group, arg.id)?;
      pending = None;
    }
    let Some(pending) = pending else {
      if !arg.force {
        return Ok(ClaimOutcome::Skipped);
      }
      let Some(entry) = row.entry else {
        return Ok(ClaimOutcome::Skipped);
      };
      // The consumer index version is allocated only once a pending row is
      // really written, so a claim that transfers nothing spends no TSO.
      let consumer_version = self.consumer_slot_version(ctx, slot).await?;
      let next = PendingMeta {
        consumer: arg.consumer.to_vec(),
        consumer_version,
        delivery_ms: arg.delivery_ms,
        delivery_cnt: arg.retry_count.unwrap_or(1),
      };
      self.pel_store(
        ctx,
        group_ref,
        ConsumerRef {
          version: consumer_version,
          consumer: arg.consumer,
        },
        arg.id,
        &next,
      )?;
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_add(1);
      add_consumer_delta(delta, arg.consumer, 1);
      return Ok(ClaimOutcome::Claimed(ClaimedEntry {
        id: arg.id,
        entry: if arg.justid { None } else { Some(entry) },
      }));
    };
    let idle = arg.now_ms.saturating_sub(pending.delivery_ms);
    if idle < arg.min_idle_ms {
      return Ok(ClaimOutcome::Skipped);
    }
    // A live pending row is owned either by the acting consumer or by a live
    // peer; a tombstone was folded into the missing-row path above.
    let (owner_ref, owner_is_acting) = if let OwnerState::Live(version) = arg.owner_state {
      (
        ConsumerRef {
          version,
          consumer: pending.consumer.as_slice(),
        },
        false,
      )
    } else {
      (
        ConsumerRef {
          version: self.consumer_slot_version(ctx, slot).await?,
          consumer: arg.consumer,
        },
        true,
      )
    };
    let Some(entry) = row.entry else {
      // The entry row is gone, so the pending row is dropped and the owner,
      // either the acting consumer or a live peer, loses one pending count.
      self.pel_delete(ctx, group_ref, owner_ref, arg.id)?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(1);
      return Ok(ClaimOutcome::Deleted(arg.id));
    };
    let consumer_version = self.consumer_slot_version(ctx, slot).await?;
    if !owner_is_acting {
      self.pel_delete(ctx, group_ref, owner_ref, arg.id)?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      add_consumer_delta(delta, arg.consumer, 1);
    }
    let next = PendingMeta {
      consumer: arg.consumer.to_vec(),
      consumer_version,
      delivery_ms: arg.delivery_ms,
      delivery_cnt: match arg.retry_count {
        Some(count) => count,
        None if arg.justid => pending.delivery_cnt,
        None => pending.delivery_cnt.saturating_add(1),
      },
    };
    self.pel_store(
      ctx,
      group_ref,
      ConsumerRef {
        version: consumer_version,
        consumer: arg.consumer,
      },
      arg.id,
      &next,
    )?;
    Ok(ClaimOutcome::Claimed(ClaimedEntry {
      id: arg.id,
      entry: if arg.justid { None } else { Some(entry) },
    }))
  }

  async fn finish_claim(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_meta: &mut GroupMeta,
    finish: ClaimFinish<'_>,
  ) -> Result<()> {
    let ClaimFinish {
      stream_version,
      group,
      consumer,
      now_ms,
      mut slot,
      mut delta,
      active,
    } = finish;
    let acting = delta.remove(consumer).unwrap_or(0);
    if active {
      slot.meta.active_ms = now_ms;
    }
    if active || acting != 0 {
      self.consumer_slot_version(ctx, &mut slot).await?;
      slot.meta.seen_ms = now_ms;
      slot.meta.pel_cnt = shift_count(slot.meta.pel_cnt, acting);
      self.consumer_store(ctx, group_meta.version, group, consumer, &slot.meta)?;
      if slot.created {
        group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
        group_meta.consumer_version_li.push(slot.meta.version);
      }
    }
    let delta_li: Vec<(Vec<u8>, i64)> = delta.into_iter().collect();
    self
      .consumer_adjust_li(ctx, group_meta.version, group, &delta_li)
      .await?;
    self.group_store(ctx, stream_version, group, group_meta)
  }
}

fn claim_time(cfg: &XClaimCfg, now_ms: u64) -> u64 {
  if let Some(time_ms) = cfg.time_ms {
    return time_ms;
  }
  match cfg.idle_ms {
    Some(idle_ms) => now_ms.saturating_sub(idle_ms),
    None => now_ms,
  }
}
