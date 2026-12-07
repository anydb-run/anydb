//! `XCLAIM` and `XAUTOCLAIM` pending-entry ownership transfer.

use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue, View},
  error::{Error, Result},
  stream::{
    ClaimedEntry, GroupMeta, PendingMeta, StreamId, XAutoClaimCfg, XAutoClaimOutcome, XClaimCfg,
    add_consumer_delta, unique_id_li,
  },
  stream_group_store::GroupRef,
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

/// Arguments of one ownership transfer.
struct ClaimArgs<'a> {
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
  /// Stream version.
  version: u64,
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
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let now = self.now_ms();
    let delivery_ms = claim_time(cfg, now);
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut out = Vec::new();
    for id in unique_id_li(id_li) {
      let args = ClaimArgs {
        group,
        consumer,
        id,
        min_idle_ms: cfg.min_idle_ms,
        delivery_ms,
        retry_count: cfg.retry_count,
        force: cfg.force,
        justid: cfg.justid,
      };
      let outcome = self
        .claim_one(&mut ctx, meta.version, &mut group_meta, &mut delta, &args)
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
    let claimed = !out.is_empty();
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          version: meta.version,
          group,
          consumer,
          now_ms: now,
          delta,
          touch: claimed,
        },
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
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
    let txn = self.begin_txn().await?;
    let view = View(&txn);
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&view, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let now = self.now_ms();
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut entry_li = Vec::new();
    let mut deleted_id_li = Vec::new();
    let budget = cfg
      .count
      .saturating_mul(10)
      .max(1)
      .min(self.cfg.max_item_cnt.max(1));
    let (begin, end) = pel_range(self.tenant_id, self.db_id, meta.version, group)?;
    let mut cursor = match start {
      StreamId::ZERO => begin,
      id => pel_key(self.tenant_id, self.db_id, meta.version, group, id)?,
    };
    let mut next_start = StreamId::ZERO;
    let mut scanned = 0_usize;
    let mut claimed = 0_usize;
    'scan: while scanned < budget && claimed < cfg.count && cursor < end {
      let page = usize::try_from(STREAM_SWEEP_PAGE).unwrap_or(usize::MAX);
      let limit = u32::try_from((budget - scanned).min(page)).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(ctx.view, &cursor, &end, limit).await?;
      if pair_li.is_empty() {
        next_start = StreamId::ZERO;
        break;
      }
      let page_len = pair_li.len();
      let last = pair_li.last().map(|(key, _)| key.clone());
      for (row_key, raw) in pair_li {
        let id = id_of_pending_key(&row_key)?;
        let pending = PendingMeta::decode(&raw)?;
        scanned = scanned.saturating_add(1);
        next_start = id.succ().unwrap_or(StreamId::ZERO);
        if now.saturating_sub(pending.delivery_ms) < cfg.min_idle_ms {
          continue;
        }
        let args = ClaimArgs {
          group,
          consumer,
          id,
          min_idle_ms: cfg.min_idle_ms,
          delivery_ms: now,
          retry_count: None,
          force: false,
          justid: cfg.justid,
        };
        let outcome = self
          .claim_one(&mut ctx, meta.version, &mut group_meta, &mut delta, &args)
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
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          version: meta.version,
          group,
          consumer,
          now_ms: now,
          delta,
          touch: touched,
        },
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(XAutoClaimOutcome {
      next_start,
      entry_li,
      deleted_id_li,
    })
  }

  async fn claim_one(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    version: u64,
    group_meta: &mut GroupMeta,
    delta: &mut HashMap<Vec<u8>, i64>,
    args: &ClaimArgs<'_>,
  ) -> Result<ClaimOutcome> {
    let pending = self.pel_get(ctx, version, args.group, args.id).await?;
    let Some(pending) = pending else {
      if !args.force {
        return Ok(ClaimOutcome::Skipped);
      }
      let Some(entry) = self.stream_entry_get(ctx, version, args.id).await? else {
        return Ok(ClaimOutcome::Skipped);
      };
      let next = PendingMeta {
        consumer: args.consumer.to_vec(),
        delivery_ms: args.delivery_ms,
        delivery_cnt: args.retry_count.unwrap_or(1),
      };
      let group_ref = GroupRef {
        version,
        group: args.group,
      };
      self.pel_store(ctx, group_ref, args.consumer, args.id, &next)?;
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_add(1);
      add_consumer_delta(delta, args.consumer, 1);
      return Ok(ClaimOutcome::Claimed(ClaimedEntry {
        id: args.id,
        entry: if args.justid { None } else { Some(entry) },
      }));
    };
    let idle = self.now_ms().saturating_sub(pending.delivery_ms);
    if idle < args.min_idle_ms {
      return Ok(ClaimOutcome::Skipped);
    }
    let Some(entry) = self.stream_entry_get(ctx, version, args.id).await? else {
      self.pel_delete(
        ctx,
        version,
        args.group,
        pending.consumer.as_slice(),
        args.id,
      )?;
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(1);
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      return Ok(ClaimOutcome::Deleted(args.id));
    };
    if pending.consumer.as_slice() != args.consumer {
      self.pel_delete(
        ctx,
        version,
        args.group,
        pending.consumer.as_slice(),
        args.id,
      )?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      add_consumer_delta(delta, args.consumer, 1);
    }
    let next = PendingMeta {
      consumer: args.consumer.to_vec(),
      delivery_ms: args.delivery_ms,
      delivery_cnt: match args.retry_count {
        Some(count) => count,
        None if args.justid => pending.delivery_cnt,
        None => pending.delivery_cnt.saturating_add(1),
      },
    };
    let group_ref = GroupRef {
      version,
      group: args.group,
    };
    self.pel_store(ctx, group_ref, args.consumer, args.id, &next)?;
    Ok(ClaimOutcome::Claimed(ClaimedEntry {
      id: args.id,
      entry: if args.justid { None } else { Some(entry) },
    }))
  }

  async fn finish_claim(
    &self,
    ctx: &mut TxnCtx<'_, '_, B>,
    group_meta: &mut GroupMeta,
    mut finish: ClaimFinish<'_>,
  ) -> Result<()> {
    let acting = finish.delta.remove(finish.consumer).unwrap_or(0);
    for (name, value) in &finish.delta {
      self
        .consumer_adjust(ctx, finish.version, finish.group, name, *value)
        .await?;
    }
    if finish.touch || acting != 0 {
      let group_ref = GroupRef {
        version: finish.version,
        group: finish.group,
      };
      let created = self
        .consumer_touch(ctx, group_ref, finish.consumer, finish.now_ms, acting)
        .await?;
      if created {
        group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
      }
    }
    self.group_store(ctx, finish.version, finish.group, group_meta)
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
