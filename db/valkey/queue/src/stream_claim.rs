//! `XCLAIM` and `XAUTOCLAIM` pending-entry ownership transfer.

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    ClaimedEntry, GroupMeta, PendingMeta, StreamEntry, StreamId, XAutoClaimCfg, XAutoClaimOutcome,
    XClaimCfg, add_consumer_delta, unique_id_li,
  },
  stream_group_store::{ConsumerTouch, GroupRef},
  stream_key::{id_of_pending_key, pel_key, pel_range},
  stream_meta::STREAM_SWEEP_PAGE,
};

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

/// Arguments of one ownership transfer.
struct ClaimArg<'a> {
  /// Group data version owning the pending rows.
  group_version: u64,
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

/// Accumulated state of one claim command.
struct ClaimFinish<'a> {
  /// Stream version owning the group metadata row.
  stream_version: u64,
  /// Group version owning the consumer and pending rows.
  group_version: u64,
  /// Group name.
  group: &'a [u8],
  /// Acting consumer.
  consumer: &'a [u8],
  /// Command timestamp.
  now_ms: u64,
  /// Pending count delta per consumer.
  delta: HashMap<Vec<u8>, i64>,
  /// Whether the acting consumer interacted successfully.
  touch: bool,
}

impl<B: KvClient + 'static> ValkeyQueue<B> {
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
    self.stream_share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let delivery_ms = claim_time(cfg, now);
    let id_li = unique_id_li(id_li);
    let pending_li = self
      .pel_li(&mut ctx, group_meta.version, group, &id_li)
      .await?;
    let entry_li = self.stream_entry_li(&mut ctx, meta.version, &id_li).await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut out = Vec::new();
    for ((id, pending), entry) in id_li.into_iter().zip(pending_li).zip(entry_li) {
      let arg = ClaimArg {
        group_version: group_meta.version,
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
      let outcome = self.claim_prepared(
        &mut ctx,
        &mut group_meta,
        &mut delta,
        &arg,
        ClaimRow { pending, entry },
      )?;
      if let ClaimOutcome::Claimed(entry) = outcome {
        out.push(entry);
      }
    }
    if let Some(last_id) = cfg.last_id
      && last_id > group_meta.last_id
    {
      group_meta.last_id = last_id;
    }
    let claimed = !out.is_empty();
    let group_version = group_meta.version;
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group_version,
          group,
          consumer,
          now_ms: now,
          delta,
          touch: claimed,
        },
      )
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `XAUTOCLAIM`: scans the pending list and claims idle entries.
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
    self.stream_share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut entry_li = Vec::new();
    let mut deleted_id_li = Vec::new();
    let budget = cfg
      .count
      .saturating_mul(10)
      .max(1)
      .min(self.cfg.max_item_cnt.max(1));
    let (begin, end) = pel_range(self.tenant_id(), self.db_id(), group_meta.version, group)?;
    let mut cursor = match start {
      StreamId::ZERO => begin,
      id => pel_key(
        self.tenant_id(),
        self.db_id(),
        group_meta.version,
        group,
        id,
      )?,
    };
    let mut next_start = StreamId::ZERO;
    let mut scanned = 0_usize;
    let mut claimed = 0_usize;
    'scan: while scanned < budget && claimed < cfg.count && cursor < end {
      let page = usize::try_from(STREAM_SWEEP_PAGE).unwrap_or(usize::MAX);
      let limit = u32::try_from((budget - scanned).min(page)).unwrap_or(u32::MAX);
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, limit)
        .await?;
      if pair_li.is_empty() {
        next_start = StreamId::ZERO;
        break;
      }
      let page_len = pair_li.len();
      let last = pair_li.last().map(|(key, _)| key.clone());
      let mut ready_li: Vec<(StreamId, PendingMeta)> = Vec::new();
      for (row_key, raw) in pair_li {
        let id = id_of_pending_key(&row_key)?;
        let pending = PendingMeta::decode(&raw)?;
        scanned = scanned.saturating_add(1);
        next_start = id.succ().unwrap_or(StreamId::ZERO);
        if now.saturating_sub(pending.delivery_ms) < cfg.min_idle_ms {
          continue;
        }
        ready_li.push((id, pending));
        if scanned >= budget {
          break;
        }
      }
      let ready_id_li: Vec<StreamId> = ready_li.iter().map(|(id, _)| *id).collect();
      let entry_page = self
        .stream_entry_li(&mut ctx, meta.version, &ready_id_li)
        .await?;
      for ((id, pending), entry) in ready_li.into_iter().zip(entry_page) {
        let arg = ClaimArg {
          group_version: group_meta.version,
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
        let outcome = self.claim_prepared(
          &mut ctx,
          &mut group_meta,
          &mut delta,
          &arg,
          ClaimRow {
            pending: Some(pending),
            entry,
          },
        )?;
        match outcome {
          ClaimOutcome::Claimed(entry) => {
            entry_li.push(entry);
            claimed = claimed.saturating_add(1);
          }
          ClaimOutcome::Deleted(id) => deleted_id_li.push(id),
          ClaimOutcome::Skipped => {}
        }
        if claimed >= cfg.count || scanned >= budget {
          break 'scan;
        }
      }
      if page_len < usize::try_from(limit).unwrap_or(usize::MAX) {
        next_start = StreamId::ZERO;
        break;
      }
      let Some(last) = last else {
        break;
      };
      cursor = last;
      cursor.push(0);
    }
    let touched = claimed > 0;
    let group_version = group_meta.version;
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group_version,
          group,
          consumer,
          now_ms: now,
          delta,
          touch: touched,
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
  fn claim_prepared(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_meta: &mut GroupMeta,
    delta: &mut HashMap<Vec<u8>, i64>,
    arg: &ClaimArg<'_>,
    row: ClaimRow,
  ) -> Result<ClaimOutcome> {
    let Some(pending) = row.pending else {
      if !arg.force {
        return Ok(ClaimOutcome::Skipped);
      }
      let Some(entry) = row.entry else {
        return Ok(ClaimOutcome::Skipped);
      };
      let next = PendingMeta {
        consumer: arg.consumer.to_vec(),
        delivery_ms: arg.delivery_ms,
        delivery_cnt: arg.retry_count.unwrap_or(1),
      };
      let group_ref = GroupRef {
        version: arg.group_version,
        group: arg.group,
      };
      self.pel_store(ctx, group_ref, arg.consumer, arg.id, &next)?;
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
    let Some(entry) = row.entry else {
      self.pel_delete(
        ctx,
        arg.group_version,
        arg.group,
        pending.consumer.as_slice(),
        arg.id,
      )?;
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(1);
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      return Ok(ClaimOutcome::Deleted(arg.id));
    };
    if pending.consumer.as_slice() != arg.consumer {
      self.pel_delete(
        ctx,
        arg.group_version,
        arg.group,
        pending.consumer.as_slice(),
        arg.id,
      )?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      add_consumer_delta(delta, arg.consumer, 1);
    }
    let next = PendingMeta {
      consumer: arg.consumer.to_vec(),
      delivery_ms: arg.delivery_ms,
      delivery_cnt: match arg.retry_count {
        Some(count) => count,
        None if arg.justid => pending.delivery_cnt,
        None => pending.delivery_cnt.saturating_add(1),
      },
    };
    let group_ref = GroupRef {
      version: arg.group_version,
      group: arg.group,
    };
    self.pel_store(ctx, group_ref, arg.consumer, arg.id, &next)?;
    Ok(ClaimOutcome::Claimed(ClaimedEntry {
      id: arg.id,
      entry: if arg.justid { None } else { Some(entry) },
    }))
  }

  async fn finish_claim(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_meta: &mut GroupMeta,
    mut finish: ClaimFinish<'_>,
  ) -> Result<()> {
    let acting = finish.delta.remove(finish.consumer).unwrap_or(0);
    let delta_li: Vec<(Vec<u8>, i64)> = finish.delta.drain().collect();
    self
      .consumer_adjust_li(ctx, finish.group_version, finish.group, &delta_li)
      .await?;
    if finish.touch || acting != 0 {
      let group_ref = GroupRef {
        version: finish.group_version,
        group: finish.group,
      };
      let created = self
        .consumer_touch(
          ctx,
          ConsumerTouch {
            group: group_ref,
            consumer: finish.consumer,
            now_ms: finish.now_ms,
            delta: acting,
            active: finish.touch,
          },
        )
        .await?;
      if created {
        group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
      }
    }
    self.group_store(ctx, finish.stream_version, finish.group, group_meta)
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
