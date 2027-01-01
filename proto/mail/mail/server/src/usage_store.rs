//! R03 `usage_delta` / `usage_rollup` wire encoding, snapshot CAS flush, and rollup folding.

use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_ROLLUP_SCHEMA, UsageDeltaRow, UsageDeltaRowKey, UsageRollupRow,
  UsageRollupRowKey,
};
use anydb_spi_kv::{KeyRange, KvErr, KvStore, KvTxn, ShardFence, WriteCond, push_unique_fence};
use anydb_spi_rel::{
  COLOCATED_TAG, DecodedKey, RelRow, RowBuilder, RowKeyAad, SpiRowCodec, decode_kv_key,
  prefix_upper, rel_table_range, shard_prefix_of, static_row_key,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, KeyspaceId, RowScratch};
use hio_ctrl::ExpBackoff;
use ihash::{HashMap, HashMapExt as _};

use super::{MAIL_USAGE_GRANULARITY_LIFETIME, MailUsageBatch, MailUsageCounters};
use crate::error::{Error, Result};

const USAGE_CAS_RETRIES: usize = 32;
const USAGE_FLUSH_CHUNK: usize = 32;
pub(super) const SCAN_PAGE_CNT: usize = 256;

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct WireUsageRow {
  pub(super) tenant_id: u64,
  pub(super) subject_kind: u8,
  pub(super) subject_id: u64,
  pub(super) engine_id: u16,
  pub(super) granularity: u8,
  pub(super) c: MailUsageCounters,
  pub(super) sealed: bool,
}

fn decode_rel_row<R: RelRow>(kv_key: &[u8], raw: &[u8]) -> Result<R> {
  let mut scratch = RowScratch::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let row = SpiRowCodec
    .decode_row_with_aad(&[], raw, &[], &mut scratch, aad)
    .map_err(|_| Error::Config("corrupt usage row"))?;
  Ok(R::decode(&row)?)
}

fn encode_rel_row<R: RelRow>(kv_key: &[u8], row: &R) -> Result<Vec<u8>> {
  let mut buf = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), kv_key);
  let mut builder = RowBuilder::new_with_aad(&mut buf, aad);
  row.encode(&mut builder)?;
  Ok(buf)
}

pub(super) fn decode_wire_row(kv_key: &[u8], raw: &[u8], is_rollup: bool) -> Result<WireUsageRow> {
  if is_rollup {
    let r = decode_rel_row::<UsageRollupRow>(kv_key, raw)?;
    Ok(WireUsageRow {
      tenant_id: r.tenant_id,
      subject_kind: r.subject_kind,
      subject_id: r.subject_id,
      engine_id: r.engine_id,
      granularity: r.granularity,
      c: MailUsageCounters {
        req_cnt: r.req_cnt,
        in_byte: r.in_byte,
        out_byte: r.out_byte,
      },
      sealed: false,
    })
  } else {
    let r = decode_rel_row::<UsageDeltaRow>(kv_key, raw)?;
    Ok(WireUsageRow {
      tenant_id: r.tenant_id,
      subject_kind: r.subject_kind,
      subject_id: r.subject_id,
      engine_id: r.engine_id,
      granularity: 0,
      c: MailUsageCounters {
        req_cnt: r.req_cnt,
        in_byte: r.in_byte,
        out_byte: r.out_byte,
      },
      sealed: r.sealed,
    })
  }
}

async fn wait_cas_retry(err: KvErr, backoff: ExpBackoff, attempt: &mut usize) -> Result<()> {
  let retry = matches!(
    err,
    KvErr::VersionMismatch
      | KvErr::KeyNotFound
      | KvErr::AlreadyExists
      | KvErr::Conflict
      | KvErr::KeyLocked
  );
  if !retry || *attempt + 1 >= USAGE_CAS_RETRIES {
    return Err(err.into());
  }
  if let Ok(n) = u32::try_from(*attempt)
    && hio_exec::try_now_ns().is_ok()
  {
    hio_exec::sleep(backoff.equal_jitter_delay(n)).await;
  }
  *attempt += 1;
  Ok(())
}

/// Flushes a folded [`MailUsageBatch`] into R03 `usage_delta` (`EngineId::MAIL`) via snapshot CAS.
pub async fn flush_mail_usage_batch<B: KvStore>(kv: &B, batch: &MailUsageBatch) -> Result<()> {
  let mut entries: Vec<_> = batch
    .iter()
    .filter(|(_, c)| !c.is_zero())
    .map(|(&k, &c)| (k, c))
    .collect();
  if entries.is_empty() {
    return Ok(());
  }
  entries.sort_unstable_by_key(|(k, _)| (k.tenant_id, k.subject_kind, k.subject_id, k.hour_ts));
  let backoff = ExpBackoff::cas();
  for chunk in entries.chunks(USAGE_FLUSH_CHUNK) {
    let (mut keys, mut fence_li) = (Vec::with_capacity(chunk.len()), Vec::with_capacity(1));
    for &(key, _) in chunk {
      let row_key = UsageDeltaRowKey {
        tenant_id: key.tenant_id,
        subject_kind: key.subject_kind,
        subject_id: key.subject_id,
        engine_id: EngineId::MAIL.get(),
        writer_epoch: 0,
        hour_ts: key.hour_ts,
      };
      let kv_key = static_row_key::<UsageDeltaRow>(&USAGE_DELTA_SCHEMA, &row_key)?;
      push_unique_fence(kv, &mut fence_li, &kv_key)?;
      keys.push(kv_key);
    }
    let key_refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let mut attempt = 0usize;
    loop {
      let mut txn = kv.begin(None).await?;
      let res = async {
        for ((&(key, counters), kv_key), cur_opt) in chunk
          .iter()
          .zip(&keys)
          .zip(txn.batch_get(&key_refs, None).await?)
        {
          let (mut row, cond) = match cur_opt {
            Some(cur) => (
              decode_rel_row::<UsageDeltaRow>(kv_key.as_slice(), &cur)?,
              WriteCond::None,
            ),
            None => (
              UsageDeltaRow {
                tenant_id: key.tenant_id,
                subject_kind: key.subject_kind,
                subject_id: key.subject_id,
                engine_id: EngineId::MAIL.get(),
                hour_ts: key.hour_ts,
                ..UsageDeltaRow::default()
              },
              WriteCond::IfAbsent,
            ),
          };
          row.req_cnt = row.req_cnt.saturating_add(counters.req_cnt);
          row.in_byte = row.in_byte.saturating_add(counters.in_byte);
          row.out_byte = row.out_byte.saturating_add(counters.out_byte);
          txn.put_cond(kv_key.clone(), encode_rel_row(kv_key, &row)?, cond)?;
        }
        Ok(())
      }
      .await;
      if let Err(err) = res {
        let _ = txn.rollback().await;
        return Err(err);
      }
      match txn.commit(&fence_li, None).await {
        Ok(_) => break,
        Err(err) => wait_cas_retry(err, backoff, &mut attempt).await?,
      }
    }
  }
  Ok(())
}

/// Folds `EngineId::MAIL` `usage_delta` rows with `hour_ts < sealed_before_hour` into `usage_rollup`,
/// probing each tenant shard at LATEST and advancing incrementally (`<= 256` rows per txn).
pub async fn fold_mail_usage_to_rollup<B: KvStore>(
  kv: &B,
  sealed_before_hour: u64,
) -> Result<usize> {
  if sealed_before_hour == 0 {
    return Ok(0);
  }
  let mut folded_cnt = 0usize;
  let (mut shard_cursor, dom_end) = (vec![COLOCATED_TAG], vec![COLOCATED_TAG + 1]);
  while shard_cursor.as_slice() < dom_end.as_slice() {
    let range = KeyRange::forward(shard_cursor.clone(), dom_end.clone(), 1);
    let Some(pair) = kv.scan(&range, None, None).await?.into_iter().next() else {
      break;
    };
    let Some(shard_prefix) = shard_prefix_of(&pair.key) else {
      shard_cursor = [pair.key.as_slice(), &[0]].concat();
      continue;
    };
    shard_cursor = prefix_upper(shard_prefix)?;
    let shard = &shard_prefix[2..];
    let Ok(b) = <[u8; 8]>::try_from(shard) else {
      continue;
    };
    if !mail_delta_visible(kv, shard).await? {
      continue;
    }
    let n =
      fold_tenant_mail_delta_paged(kv, u64::from_be_bytes(b), shard, sealed_before_hour).await?;
    folded_cnt = folded_cnt.saturating_add(n);
  }
  Ok(folded_cnt)
}

async fn mail_delta_visible<B: KvStore>(kv: &B, shard: &[u8]) -> Result<bool> {
  let (start, end) = rel_table_range(true, shard, sys_table_id::USAGE_DELTA)?;
  let range = KeyRange::forward(start, end, 1);
  let page = kv.scan(&range, None, None).await?;
  Ok(!page.is_empty())
}

async fn fold_page_in_txn<B: KvStore>(
  kv: &B,
  txn: &mut B::Txn,
  tid: u64,
  cursor: &[u8],
  delta_end: &[u8],
  sealed_before_hour: u64,
) -> Result<(Vec<ShardFence>, usize, Option<Vec<u8>>)> {
  let pairs = txn
    .scan(
      &KeyRange::forward(cursor.to_vec(), delta_end.to_vec(), SCAN_PAGE_CNT),
      None,
    )
    .await?;
  let Some(last) = pairs.last() else {
    return Ok((Vec::new(), 0, None));
  };
  let next_opt = (pairs.len() == SCAN_PAGE_CNT).then(|| [last.key.as_slice(), &[0]].concat());
  let mut agg: HashMap<(u8, u64), MailUsageCounters> = HashMap::new();
  let mut delete_keys = Vec::new();
  for pair in pairs {
    if !matches!(
      decode_kv_key(&pair.key)?,
      Some(DecodedKey::Row { table, .. }) if table == sys_table_id::USAGE_DELTA
    ) {
      continue;
    }
    let row = decode_rel_row::<UsageDeltaRow>(&pair.key, &pair.val)?;
    if row.tenant_id == tid
      && row.engine_id == EngineId::MAIL.get()
      && !row.sealed
      && row.hour_ts < sealed_before_hour
    {
      let inc = MailUsageCounters {
        req_cnt: row.req_cnt,
        in_byte: row.in_byte,
        out_byte: row.out_byte,
      };
      agg
        .entry((row.subject_kind, row.subject_id))
        .and_modify(|c| c.add(inc))
        .or_insert(inc);
      delete_keys.push(pair.key);
    }
  }
  if delete_keys.is_empty() {
    return Ok((Vec::new(), 0, next_opt));
  }
  let mut items: Vec<_> = agg.into_iter().collect();
  items.sort_unstable_by_key(|&(k, _)| k);
  let r_keys: Vec<Vec<u8>> = items
    .iter()
    .map(|&((sk, sid), _)| {
      static_row_key::<UsageRollupRow>(
        &USAGE_ROLLUP_SCHEMA,
        &UsageRollupRowKey {
          tenant_id: tid,
          subject_kind: sk,
          subject_id: sid,
          engine_id: EngineId::MAIL.get(),
          granularity: MAIL_USAGE_GRANULARITY_LIFETIME,
          period_ts: 0,
        },
      )
      .map_err(Error::from)
    })
    .collect::<Result<_>>()?;
  let r_refs: Vec<&[u8]> = r_keys.iter().map(Vec::as_slice).collect();
  let existing = txn.batch_get(&r_refs, None).await?;
  let mut fence_li = Vec::with_capacity(1);
  for ((&((sk, sid), inc), r_key), prev_opt) in items.iter().zip(r_keys).zip(existing) {
    let (mut next, cond) = match prev_opt {
      Some(prev_raw) => (
        decode_rel_row::<UsageRollupRow>(&r_key, &prev_raw)?,
        WriteCond::None,
      ),
      None => (
        UsageRollupRow {
          tenant_id: tid,
          subject_kind: sk,
          subject_id: sid,
          engine_id: EngineId::MAIL.get(),
          granularity: MAIL_USAGE_GRANULARITY_LIFETIME,
          period_ts: 0,
          ..UsageRollupRow::default()
        },
        WriteCond::IfAbsent,
      ),
    };
    next.req_cnt = next.req_cnt.saturating_add(inc.req_cnt);
    next.in_byte = next.in_byte.saturating_add(inc.in_byte);
    next.out_byte = next.out_byte.saturating_add(inc.out_byte);
    push_unique_fence(kv, &mut fence_li, &r_key)?;
    let encoded = encode_rel_row(&r_key, &next)?;
    txn.put_cond(r_key, encoded, cond)?;
  }
  for dk in &delete_keys {
    push_unique_fence(kv, &mut fence_li, dk)?;
    txn.delete(dk.clone())?;
  }
  Ok((fence_li, delete_keys.len(), next_opt))
}

async fn fold_tenant_mail_delta_paged<B: KvStore>(
  kv: &B,
  tid: u64,
  shard: &[u8],
  sealed_before_hour: u64,
) -> Result<usize> {
  let (mut cursor, delta_end) = rel_table_range(true, shard, sys_table_id::USAGE_DELTA)?;
  let (backoff, mut total_folded) = (ExpBackoff::cas(), 0usize);
  while cursor.as_slice() < delta_end.as_slice() {
    let mut attempt = 0usize;
    let page_next = loop {
      let mut txn = kv.begin(None).await?;
      let (fence_li, count, next_opt) =
        match fold_page_in_txn(kv, &mut txn, tid, &cursor, &delta_end, sealed_before_hour).await {
          Ok(v) => v,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err);
          }
        };
      if count == 0 {
        let _ = txn.rollback().await;
        break next_opt;
      }
      match txn.commit(&fence_li, None).await {
        Ok(_) => {
          total_folded = total_folded.saturating_add(count);
          break next_opt;
        }
        Err(err) => wait_cas_retry(err, backoff, &mut attempt).await?,
      }
    };
    let Some(next) = page_next else { break };
    cursor = next;
  }
  Ok(total_folded)
}
