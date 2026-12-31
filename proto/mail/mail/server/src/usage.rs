//! Zero-lock mail traffic metering, R03 `usage_delta`/`usage_rollup` persistence,
//! and parent-child tenant subtree aggregation helpers (`EM1_03`).

#[path = "usage_store.rs"]
mod usage_store;

use std::rc::Rc;

use anydb_rel_sys::collect_tenant_subtree_in_txn;
use anydb_spi_kv::{KeyRange, KvStore, KvTxn};
use anydb_spi_rel::{DecodedKey, decode_kv_key, rel_table_range};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{EngineId, TableId, TenantId};
use ihash::{HashMap, HashMapExt as _};
use usage_store::{SCAN_PAGE_CNT, WireUsageRow, decode_wire_row};
pub use usage_store::{flush_mail_usage_batch, fold_mail_usage_to_rollup};

use crate::error::{Error, Result};

/// Subject discriminant for per-tenant usage rows (`USAGE_SUBJECT_TENANT`).
pub const MAIL_USAGE_SUBJECT_TENANT: u8 = 3;
/// Subject discriminant for per-mail-domain usage rows (`USAGE_SUBJECT_MAIL_DOMAIN`).
pub const MAIL_USAGE_SUBJECT_MAIL_DOMAIN: u8 = 4;
/// Subject discriminant for per-mail-quota-group usage rows (`USAGE_SUBJECT_MAIL_GROUP`).
pub const MAIL_USAGE_SUBJECT_MAIL_GROUP: u8 = 5;
/// Milliseconds per hourly metering bucket.
pub const MAIL_USAGE_HOUR_MS: u64 = 3_600_000;
/// Lifetime rollup granularity tag (`GRANULARITY_LIFETIME`).
pub const MAIL_USAGE_GRANULARITY_LIFETIME: u8 = 0;

/// Five authoritative SMTP / mail-pipeline traffic settlement points.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MailUsagePoint {
  /// Inbound message accepted and stored or dispatched.
  InboundAccept,
  /// Inbound recipient or message permanently rejected.
  InboundReject,
  /// Outbound outbox delivery succeeded.
  OutboundSuccess,
  /// Outbound delivery permanently bounced or dead-lettered.
  OutboundBounce,
  /// Inbound message forwarded via verified forward route.
  ForwardSuccess,
}

/// Zero-allocation, `Copy` traffic sample emitted at one mail settlement point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MailUsageDelta {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Originating or receiving mail domain identifier (`0` if unknown).
  pub domain_id: u64,
  /// Assigned mail quota group identifier (`0` if unbound).
  pub quota_group_id: u64,
  /// Settlement point tag.
  pub point: MailUsagePoint,
  /// Message count attributed to `req_cnt`.
  pub msg_cnt: u64,
  /// Ingress byte count attributed to `in_byte`.
  pub in_byte: u64,
  /// Egress byte count attributed to `out_byte`.
  pub out_byte: u64,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

impl MailUsageDelta {
  /// Returns the UTC hourly bucket index matching `usage_delta.hour_ts`.
  #[inline]
  #[must_use]
  pub const fn hour_ts(self) -> u64 {
    self.now_ms / MAIL_USAGE_HOUR_MS
  }

  /// Returns `true` when all counters are zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(self) -> bool {
    self.msg_cnt == 0 && self.in_byte == 0 && self.out_byte == 0
  }
}

/// Zero-lock, zero-allocation metering sink invoked by [`crate::MailServer`].
pub trait MailUsageSink {
  /// Records one settled mail traffic sample without synchronous KV I/O.
  fn record(&self, delta: MailUsageDelta);
}

/// Default no-op sink used when usage metering is unattached.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopMailUsageSink;
impl MailUsageSink for NoopMailUsageSink {
  #[inline]
  fn record(&self, _delta: MailUsageDelta) {}
}
impl<T: MailUsageSink + ?Sized> MailUsageSink for Rc<T> {
  #[inline]
  fn record(&self, delta: MailUsageDelta) {
    (**self).record(delta);
  }
}

/// Cloneable type-erased per-core handle implementing [`MailUsageSink`].
#[derive(Clone)]
pub struct MailUsageHandle {
  inner: Rc<dyn MailUsageSink>,
}
impl MailUsageHandle {
  /// Wraps a concrete per-core sink implementation.
  #[must_use]
  pub fn new<S: MailUsageSink + 'static>(sink: S) -> Self {
    Self {
      inner: Rc::new(sink),
    }
  }
  /// Returns a no-op handle.
  #[must_use]
  pub fn noop() -> Self {
    Self::new(NoopMailUsageSink)
  }
}
impl Default for MailUsageHandle {
  fn default() -> Self {
    Self::noop()
  }
}
impl MailUsageSink for MailUsageHandle {
  #[inline]
  fn record(&self, delta: MailUsageDelta) {
    self.inner.record(delta);
  }
}

#[inline]
pub(crate) const fn make_usage_delta(
  point: MailUsagePoint,
  tenant_id: TenantId,
  domain_id: u64,
  quota_group_id: u64,
  byte_len: u64,
  now_ms: u64,
) -> MailUsageDelta {
  let (in_byte, out_byte) = match point {
    MailUsagePoint::InboundAccept | MailUsagePoint::InboundReject => (byte_len, 0),
    _ => (0, byte_len),
  };
  MailUsageDelta {
    tenant_id,
    domain_id,
    quota_group_id,
    point,
    msg_cnt: 1,
    in_byte,
    out_byte,
    now_ms,
  }
}

macro_rules! def_usage_recorders {
  ($(($fn_name:ident, $point:ident, $arg:ident)),+ $(,)?) => {$(
    /// Records one settled mail traffic point (`req_cnt = 1`).
    #[inline]
    pub fn $fn_name<U: MailUsageSink>(usage: &U, tenant_id: TenantId, domain_id: u64, quota_group_id: u64, $arg: u64, now_ms: u64) {
      usage.record(make_usage_delta(MailUsagePoint::$point, tenant_id, domain_id, quota_group_id, $arg, now_ms));
    }
  )+};
}

def_usage_recorders!(
  (record_inbound_accept, InboundAccept, in_byte),
  (record_inbound_reject, InboundReject, in_byte),
  (record_outbound_success, OutboundSuccess, out_byte),
  (record_outbound_bounce, OutboundBounce, out_byte),
  (record_forward_success, ForwardSuccess, out_byte),
);

/// Bucket key for worker-local mail usage aggregation prior to KV flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MailUsageBucketKey {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Subject discriminant (`3` tenant, `4` domain, `5` quota group).
  pub subject_kind: u8,
  /// Subject identifier (`tenant_id`, `domain_id`, or `quota_group_id`).
  pub subject_id: u64,
  /// UTC hour bucket (`now_ms / 3_600_000`).
  pub hour_ts: u64,
}

/// Aggregated traffic counters for one [`MailUsageBucketKey`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MailUsageCounters {
  /// Total settled message count (`req_cnt`).
  pub req_cnt: u64,
  /// Total ingress bytes (`in_byte`).
  pub in_byte: u64,
  /// Total egress bytes (`out_byte`).
  pub out_byte: u64,
}

impl MailUsageCounters {
  /// Adds `other` using saturating arithmetic.
  #[inline]
  pub fn add(&mut self, other: Self) {
    self.req_cnt = self.req_cnt.saturating_add(other.req_cnt);
    self.in_byte = self.in_byte.saturating_add(other.in_byte);
    self.out_byte = self.out_byte.saturating_add(other.out_byte);
  }

  /// Returns `true` when all counters are zero.
  #[inline]
  #[must_use]
  pub const fn is_zero(self) -> bool {
    self.req_cnt == 0 && self.in_byte == 0 && self.out_byte == 0
  }
}

/// Per-core aggregated mail usage batch transferred over `LocalUsageTx`.
pub type MailUsageBatch = HashMap<MailUsageBucketKey, MailUsageCounters>;

/// Folds one [`MailUsageDelta`] into tenant, domain, and quota-group buckets inside `batch`.
pub fn fold_delta_into_batch(batch: &mut MailUsageBatch, delta: &MailUsageDelta) {
  if delta.is_zero() {
    return;
  }
  let (hour_ts, tid) = (delta.hour_ts(), delta.tenant_id.get());
  let inc = MailUsageCounters {
    req_cnt: delta.msg_cnt,
    in_byte: delta.in_byte,
    out_byte: delta.out_byte,
  };
  for (subject_kind, subject_id) in [
    (MAIL_USAGE_SUBJECT_TENANT, tid),
    (MAIL_USAGE_SUBJECT_MAIL_DOMAIN, delta.domain_id),
    (MAIL_USAGE_SUBJECT_MAIL_GROUP, delta.quota_group_id),
  ] {
    if subject_id != 0 {
      let key = MailUsageBucketKey {
        tenant_id: tid,
        subject_kind,
        subject_id,
        hour_ts,
      };
      batch
        .entry(key)
        .and_modify(|cur| cur.add(inc))
        .or_insert(inc);
    }
  }
}

/// Merges `src` batch into `dst`.
pub fn merge_mail_usage_batch(dst: &mut MailUsageBatch, src: MailUsageBatch) {
  for (key, c) in src {
    if !c.is_zero() {
      dst.entry(key).and_modify(|cur| cur.add(c)).or_insert(c);
    }
  }
}

/// Aggregated mail traffic counters combining unsealed deltas and rolled-up summaries.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MailTrafficSummary {
  /// Total settled messages (`usage_delta.req_cnt + usage_rollup.req_cnt`).
  pub req_cnt: u64,
  /// Total ingress bytes (`usage_delta.in_byte + usage_rollup.in_byte`).
  pub in_byte: u64,
  /// Total egress bytes (`usage_delta.out_byte + usage_rollup.out_byte`).
  pub out_byte: u64,
  /// Portion of `req_cnt` currently in `usage_delta`.
  pub delta_req_cnt: u64,
  /// Portion of `req_cnt` currently in `usage_rollup`.
  pub rollup_req_cnt: u64,
}

impl MailTrafficSummary {
  fn add_row(&mut self, row: &WireUsageRow, is_delta: bool) {
    self.req_cnt = self.req_cnt.saturating_add(row.c.req_cnt);
    self.in_byte = self.in_byte.saturating_add(row.c.in_byte);
    self.out_byte = self.out_byte.saturating_add(row.c.out_byte);
    if is_delta {
      self.delta_req_cnt = self.delta_req_cnt.saturating_add(row.c.req_cnt);
    } else {
      self.rollup_req_cnt = self.rollup_req_cnt.saturating_add(row.c.req_cnt);
    }
  }
}

/// Snapshot-consistent subtree aggregation result for [`query_mail_usage_subtree`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MailSubtreeUsageReport {
  /// Subtree root tenant queried.
  pub root_tenant_id: u64,
  /// All discovered tenant identifiers inside the subtree (`[root, children...]`).
  pub tenant_ids: Vec<TenantId>,
  /// Total tenant-level mail traffic across the subtree (`USAGE_SUBJECT_TENANT`).
  pub total: MailTrafficSummary,
  /// Per-domain traffic rows `(tenant_id, domain_id, summary)` (`USAGE_SUBJECT_MAIL_DOMAIN`).
  pub by_domain: Vec<(u64, u64, MailTrafficSummary)>,
  /// Per-quota-group traffic rows `(tenant_id, group_id, summary)` (`USAGE_SUBJECT_MAIL_GROUP`).
  pub by_group: Vec<(u64, u64, MailTrafficSummary)>,
}

async fn scan_table_pages<T: KvTxn, F: FnMut(&[u8], &[u8]) -> Result<()>>(
  txn: &T,
  shard: &[u8],
  table_id: TableId,
  mut on_val: F,
) -> Result<()> {
  let (mut cursor, end) = rel_table_range(true, shard, table_id)?;
  while end.is_empty() || cursor.as_slice() < end.as_slice() {
    let pairs = txn
      .scan(&KeyRange::forward(cursor, end.clone(), SCAN_PAGE_CNT), None)
      .await?;
    let Some(last) = pairs.last() else { break };
    let next = (pairs.len() == SCAN_PAGE_CNT).then(|| [last.key.as_slice(), &[0]].concat());
    for pair in pairs {
      if matches!(decode_kv_key(&pair.key), Ok(Some(DecodedKey::Row { .. }))) {
        on_val(&pair.key, &pair.val)?;
      }
    }
    let Some(n) = next else { break };
    cursor = n;
  }
  Ok(())
}

/// Discovers `root_tenant` and all descendants via `tenant_child` inside one snapshot transaction.
pub async fn collect_tenant_subtree<B: KvStore>(
  kv: &B,
  root_tenant: TenantId,
) -> Result<Vec<TenantId>> {
  let mut txn = kv.begin(None).await?;
  let res = collect_tenant_subtree_in_txn(&mut txn, root_tenant)
    .await
    .map_err(Error::from);
  let _ = txn.rollback().await;
  res
}

/// Aggregates `EngineId::MAIL` traffic (`usage_delta` + `usage_rollup`) across `caller_tenant`'s
/// `tenant_child` subtree in a single snapshot transaction.
pub async fn query_mail_usage_subtree<B: KvStore>(
  kv: &B,
  caller_tenant: TenantId,
) -> Result<MailSubtreeUsageReport> {
  query_mail_usage_scoped(kv, caller_tenant, caller_tenant).await
}

/// Queries `target_tenant`'s subtree only when `target_tenant` lies inside `caller_tenant`'s
/// `tenant_child` subtree inside a single snapshot transaction; rejects sibling or ancestor access
/// with [`Error::PermissionDenied`].
pub async fn query_mail_usage_scoped<B: KvStore>(
  kv: &B,
  caller_tenant: TenantId,
  target_tenant: TenantId,
) -> Result<MailSubtreeUsageReport> {
  let sort = |m: HashMap<(u64, u64), MailTrafficSummary>| {
    let mut v: Vec<_> = m.into_iter().map(|((t, id), s)| (t, id, s)).collect();
    v.sort_unstable_by_key(|&(t, id, _)| (t, id));
    v
  };
  let mut txn = kv.begin(None).await?;
  let res: Result<MailSubtreeUsageReport> = async {
    if caller_tenant != target_tenant
      && !collect_tenant_subtree_in_txn(&mut txn, caller_tenant)
        .await?
        .contains(&target_tenant)
    {
      return Err(Error::PermissionDenied);
    }
    let tenant_ids = collect_tenant_subtree_in_txn(&mut txn, target_tenant).await?;
    type UsageSummaryMap = HashMap<(u64, u64), MailTrafficSummary>;
    type SubtreeUsageAcc = (MailTrafficSummary, UsageSummaryMap, UsageSummaryMap);
    let (mut total, mut domains, mut groups): SubtreeUsageAcc = (
      MailTrafficSummary::default(),
      HashMap::<_, _>::new(),
      HashMap::<_, _>::new(),
    );
    for &tid in &tenant_ids {
      let shard = tid.get().to_be_bytes();
      for (table, is_d) in [
        (sys_table_id::USAGE_DELTA, true),
        (sys_table_id::USAGE_ROLLUP, false),
      ] {
        scan_table_pages(&txn, &shard, table, |key, val| {
          let r = decode_wire_row(key, val, !is_d)?;
          let ok = if is_d {
            !r.sealed
          } else {
            r.granularity == MAIL_USAGE_GRANULARITY_LIFETIME
          };
          if r.engine_id == EngineId::MAIL.get() && ok {
            match r.subject_kind {
              MAIL_USAGE_SUBJECT_TENANT => total.add_row(&r, is_d),
              MAIL_USAGE_SUBJECT_MAIL_DOMAIN => domains
                .entry((r.tenant_id, r.subject_id))
                .or_default()
                .add_row(&r, is_d),
              MAIL_USAGE_SUBJECT_MAIL_GROUP => groups
                .entry((r.tenant_id, r.subject_id))
                .or_default()
                .add_row(&r, is_d),
              _ => {}
            }
          }
          Ok(())
        })
        .await?;
      }
    }
    Ok(MailSubtreeUsageReport {
      root_tenant_id: target_tenant.get(),
      tenant_ids,
      total,
      by_domain: sort(domains),
      by_group: sort(groups),
    })
  }
  .await;
  let _ = txn.rollback().await;
  res
}
