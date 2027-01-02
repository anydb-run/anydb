//! `S3Store` quota enforcement, snapshot-consistent seeding fence, and `?quota`/`?usage` endpoints.

mod part_quota;

use anydb_base::{MetaUsageDelta, RawUsageDelta};
use anydb_obj_s3::{ObjectCurrentRecord, key::object_current_key};
use anydb_spi_kv::{CdcSource, KeyRange, KeyVersion, KvStore, KvTxn, ShardFence, WriteCond};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_spi_type::TenantId;
use anydb_tenant::ResourceRecord;
use hio::srv::{Response, StatusCode};
use hio_exec::try_join;
pub(crate) use part_quota::PartQuotaReq;

use crate::{
  auth::{CAP_S3_ADMIN, CAP_S3_READ, check_gate_fresh_synced},
  bucket_cfg::{BucketVersioningState, CFG_QUOTA, CFG_VERSIONING},
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  meta::{
    S3Store, ScopedBlobCoord, VersionListEntry, WriteIntentRecord, WriteIntentState,
    bucket_cfg_key, decode_version_list_key, push_unique_fence, version_list_bucket_range,
    version_list_object_range, write_intent_key,
  },
  usage_quota::{
    QuotaReservation, QuotaScopeKey, S3BucketQuotaCfg, S3QuotaLeaseSpi, S3UsageAccumulator,
    S3UsageBucketKey, S3UsageCounters, S3UsageSink,
  },
  xml_config::{parse_quota_xml, render_quota_xml},
  xml_version::render_bucket_usage_xml,
};

/// Maximum bounded reconciliation rounds for one uncertain quota entry.
const RECONCILE_MAX_ROUNDS: usize = 4;

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct UsageDeltaSummary {
  pub logical_bytes: i64,
  pub obj_cnt: i64,
  pub meta_bytes: i64,
}

/// Unified quota reservation request shared across `PutObject`, `CopyObject`, and `CompleteMultipartUpload`.
pub(crate) struct WriteQuotaReq<'a> {
  pub session: &'a AuthSession,
  pub res: &'a ResourceRecord,
  pub versioning: BucketVersioningState,
  pub key: &'a str,
  pub known_prev: Option<Option<&'a ObjectCurrentRecord>>,
  pub new_size: u64,
  pub prefetched_quota: Option<Option<(S3BucketQuotaCfg, KeyVersion)>>,
}

/// Committed object write metadata recorded into quota ledger and usage accumulator.
pub(crate) struct WriteUsageCommit<'a> {
  pub tenant_id: TenantId,
  pub res: &'a ResourceRecord,
  pub commit_ts: KeyVersion,
  pub delta: UsageDeltaSummary,
  pub ingress_bytes: u64,
  pub now_ms: u64,
  pub had_quota_guard: bool,
}

/// Inputs for parallel publication validation and pre-write KV fetch inside `PutObject` commit.
pub(crate) struct PutCommitFetchReq<'a, L: S3QuotaLeaseSpi + 'static> {
  pub session: &'a AuthSession,
  pub res: &'a ResourceRecord,
  pub quota_guard: Option<&'a QuotaReservation<L>>,
  pub cur_key: &'a [u8],
  pub new_coord: Option<ScopedBlobCoord>,
  pub intent_key: Option<&'a [u8]>,
}

/// Outcome of `fetch_put_commit_state` inside a `PutObject` commit transaction.
pub(crate) enum PutCommitFetchOutcome {
  Ready(Option<ObjectCurrentRecord>),
  Retry(S3Error),
  IntentBlocked,
}

/// Scans live logical usage for `bucket_id` under one MVCC read transaction snapshot
/// via lightweight `VersionListEntry` rows (zero `inline_data` read amplification).
pub(crate) async fn scan_bucket_logical_usage_at_kv<B: KvStore>(
  kv: &B,
  bucket_id: u64,
) -> S3Result<(u64, u64, KeyVersion)> {
  let snap = kv.begin(None).await?;
  let snapshot_ts = KeyVersion::new(snap.start_ts());
  let scan_res: S3Result<(u64, u64)> = async {
    let versioning = match snap
      .get(&bucket_cfg_key(bucket_id, CFG_VERSIONING), None)
      .await?
    {
      Some(raw) => icode::decode::<BucketVersioningState>(&raw)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt BucketVersioningState"))?,
      None => BucketVersioningState::Unversioned,
    };
    let mut bytes = 0u64;
    let mut objs = 0u64;
    let (mut lower, upper) = version_list_bucket_range(bucket_id);
    let mut prev_key: Option<String> = None;
    'scan: while lower < upper {
      let batch = snap
        .scan(&KeyRange::forward(lower, upper.clone(), 256), None)
        .await?;
      let Some(last) = batch.last() else {
        break;
      };
      let mut skip_floor: Option<Vec<u8>> = None;
      for pair in &batch {
        if let Some(floor) = skip_floor.as_ref() {
          if &pair.key < floor {
            continue;
          }
          skip_floor = None;
        }
        let Some((row_bid, key)) = decode_version_list_key(&pair.key) else {
          continue;
        };
        if row_bid != bucket_id {
          break 'scan;
        }
        let entry: VersionListEntry = icode::decode(&pair.val)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt VersionListEntry"))?;
        if versioning == BucketVersioningState::Unversioned {
          if prev_key.as_deref() == Some(key.as_str()) {
            let skip = version_list_object_range(bucket_id, &key).1;
            if last.key >= skip {
              skip_floor = Some(skip);
              continue;
            }
            lower = skip;
            continue 'scan;
          }
          prev_key = Some(key.clone());
          if !entry.is_delete_marker() {
            bytes = bytes.saturating_add(entry.size_byte);
            objs = objs.saturating_add(1);
          }
          let skip = version_list_object_range(bucket_id, &key).1;
          if last.key >= skip {
            skip_floor = Some(skip);
          } else {
            lower = skip;
            continue 'scan;
          }
        } else if !entry.is_delete_marker() {
          bytes = bytes.saturating_add(entry.size_byte);
          objs = objs.saturating_add(1);
        }
      }
      if batch.len() < 256 {
        break;
      }
      lower = last.key.clone();
      lower.push(0);
    }
    Ok((bytes, objs))
  }
  .await;

  let rb = snap.rollback().await;
  let (bytes, objs) = scan_res?;
  rb?;
  Ok((bytes, objs, snapshot_ts))
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Borrows the live logical usage of `bucket_id` under one MVCC snapshot.
  pub(crate) async fn scan_bucket_logical_usage_at(
    &self,
    bucket_id: u64,
  ) -> S3Result<(u64, u64, KeyVersion)> {
    scan_bucket_logical_usage_at_kv(self.plane.store(), bucket_id).await
  }

  pub(crate) async fn load_quota_cfg_versioned(
    &self,
    bucket_id: u64,
    incarnation: u64,
  ) -> S3Result<Option<(S3BucketQuotaCfg, KeyVersion)>> {
    let key = bucket_cfg_key(bucket_id, CFG_QUOTA);
    let Some(versioned) = self.plane.store().get_versioned(&key, None, None).await? else {
      return Ok(None);
    };
    let cfg: S3BucketQuotaCfg = icode::decode(&versioned.val)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt bucket configuration"))?;
    Ok((cfg.incarnation == incarnation).then_some((cfg, versioned.version)))
  }

  /// Loads only `ObjectCurrentRecord` without fetching or decoding `ObjectExtraMeta`.
  pub(crate) async fn load_current_record_only(
    &self,
    bucket_id: u64,
    key: &str,
  ) -> S3Result<Option<ObjectCurrentRecord>> {
    let kv = self.plane.store();
    let cur_key = object_current_key(bucket_id, key);
    let Some(raw) = retry_s3_kv(8, || async {
      kv.get(cur_key.as_slice(), None, None)
        .await
        .map_err(S3Error::from)
    })
    .await?
    else {
      return Ok(None);
    };
    let cur: ObjectCurrentRecord = icode::decode(&raw)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))?;
    Ok(Some(cur))
  }

  /// Validates and consumes a pre-fetched write-intent row inside `txn`.
  pub(crate) fn consume_fetched_write_intent_in_txn(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    coord: ScopedBlobCoord,
    raw: Option<&[u8]>,
  ) -> S3Result<bool> {
    let Some(bytes) = raw else {
      return Ok(false);
    };
    let Ok(rec) = icode::decode::<WriteIntentRecord>(bytes) else {
      return Ok(false);
    };
    if rec.state != WriteIntentState::Armed || rec.coord != coord {
      return Ok(false);
    }
    let key = write_intent_key(&coord);
    push_unique_fence(self.plane.store(), fence_li, &key)?;
    txn.delete_cond(key, WriteCond::IfPresent)?;
    Ok(true)
  }

  /// Parallelizes `check_publication` with transactional `cur_key` / write-intent reads.
  pub(crate) async fn fetch_put_commit_state(
    &self,
    txn: &mut B::Txn,
    fence_li: &mut Vec<ShardFence>,
    req: PutCommitFetchReq<'_, L>,
  ) -> S3Result<PutCommitFetchOutcome> {
    let ((), cur_and_intent) = match try_join(
      self.check_publication(req.session, req.res, req.quota_guard),
      async {
        if let Some(ikey) = req.intent_key {
          txn
            .batch_get(&[req.cur_key, ikey], None)
            .await
            .map_err(S3Error::from)
        } else {
          Ok(vec![
            txn.get(req.cur_key, None).await.map_err(S3Error::from)?,
          ])
        }
      },
    )
    .await
    {
      Ok(res) => res,
      Err(err) => return Ok(PutCommitFetchOutcome::Retry(err)),
    };
    let mut vals = cur_and_intent.into_iter();
    let prev_cur_raw = vals.next().flatten();
    if let Some(coord) = req.new_coord {
      let intent_raw = vals.next().flatten();
      match self.consume_fetched_write_intent_in_txn(txn, fence_li, coord, intent_raw.as_deref()) {
        Ok(true) => {}
        Ok(false) => return Ok(PutCommitFetchOutcome::IntentBlocked),
        Err(err) => return Ok(PutCommitFetchOutcome::Retry(err)),
      }
    }
    let prev_cur = prev_cur_raw
      .map(|raw| {
        icode::decode::<ObjectCurrentRecord>(&raw)
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt ObjectCurrentRecord"))
      })
      .transpose()?;
    Ok(PutCommitFetchOutcome::Ready(prev_cur))
  }

  /// Read policy under the publication lock. The pre-body reservation may have
  /// been made before a concurrent enable, update or removal of the quota.
  pub(crate) async fn check_publication(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    guard: Option<&QuotaReservation<L>>,
  ) -> S3Result<()> {
    let ((), loaded) = try_join(
      self.check_locked_bucket(session, res),
      self.load_quota_cfg_versioned(res.resource_id, res.incarnation),
    )
    .await?;
    let cfg = loaded.as_ref().map(|(cfg, _)| *cfg);
    let cfg_ver = loaded.as_ref().map(|(_, ver)| *ver);
    // A committed DELETE may have lost its response. Retire the old ledger
    // before dispatching any write whose outcome cannot be charged to it.
    if cfg.is_none() {
      self.quota.evict_bucket(QuotaScopeKey {
        tenant_id: session.tenant_id,
        bucket_id: res.resource_id,
        incarnation: res.incarnation,
      });
    }
    let guard_cfg = guard.map(QuotaReservation::policy);
    let guard_ver = guard.and_then(QuotaReservation::cfg_version);
    if cfg != guard_cfg || guard_ver.is_some_and(|ver| cfg_ver != Some(ver)) {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "bucket quota changed during write",
      ));
    }
    Ok(())
  }

  /// Boundedly reconciles an uncertain quota entry against live KV usage.
  pub(crate) async fn ensure_uncertain_reconciled(&self, scope_key: QuotaScopeKey) -> S3Result<()> {
    for _ in 0..RECONCILE_MAX_ROUNDS {
      if !self.quota.is_uncertain(scope_key) || !self.quota.is_seeded(scope_key) {
        return Ok(());
      }
      if self.quota.is_reconciling(scope_key) {
        self.quota.wait_reconcile(scope_key).await;
        continue;
      }
      let guard = self.quota.begin_reconcile(scope_key);
      let (bytes, objs, snapshot_ts) = self
        .scan_bucket_logical_usage_at(scope_key.bucket_id)
        .await?;
      self
        .quota
        .complete_reconcile(guard, snapshot_ts, bytes, objs);
    }
    Ok(())
  }

  async fn ensure_quota_seeded(
    &self,
    scope_key: QuotaScopeKey,
    mut cfg: (S3BucketQuotaCfg, KeyVersion),
  ) -> S3Result<Option<(S3BucketQuotaCfg, KeyVersion)>> {
    loop {
      if self.quota.is_seeded(scope_key) {
        if self.quota.sync_cfg_version(scope_key, cfg.1) {
          continue;
        }
        return Ok(Some(cfg));
      }
      if self.quota.is_seeding(scope_key) {
        self.quota.wait_seeding(scope_key).await;
        let Some(fresh) = self
          .load_quota_cfg_versioned(scope_key.bucket_id, scope_key.incarnation)
          .await?
        else {
          return Ok(None);
        };
        cfg = fresh;
        continue;
      }

      let guard = self.quota.begin_seed(scope_key);
      let (used_bytes, used_objs, snapshot_ts) = self
        .scan_bucket_logical_usage_at(scope_key.bucket_id)
        .await?;
      let fresh_cfg = self
        .load_quota_cfg_versioned(scope_key.bucket_id, scope_key.incarnation)
        .await?;
      self.quota.complete_seed(
        guard,
        fresh_cfg.as_ref().map(|(cfg, _)| *cfg),
        snapshot_ts,
        used_bytes,
        used_objs,
      );

      if self.quota.is_seeded(scope_key) {
        if let Some((_, fresh_ver)) = fresh_cfg
          && self.quota.sync_cfg_version(scope_key, fresh_ver)
        {
          let Some(reloaded) = self
            .load_quota_cfg_versioned(scope_key.bucket_id, scope_key.incarnation)
            .await?
          else {
            return Ok(None);
          };
          cfg = reloaded;
          continue;
        }
        return Ok(fresh_cfg);
      }
      let Some(reloaded) = self
        .load_quota_cfg_versioned(scope_key.bucket_id, scope_key.incarnation)
        .await?
      else {
        return Ok(None);
      };
      cfg = reloaded;
    }
  }

  /// Checks tenant gate, loads `CFG_QUOTA` at most once, seeds safely, and reserves net delta.
  pub(crate) async fn reserve_object_write_quota(
    &self,
    req: WriteQuotaReq<'_>,
  ) -> S3Result<Option<QuotaReservation<L>>> {
    let gate = if let Ok(gate) = self.plane.check_gate_fresh(req.session.tenant_id) {
      gate
    } else {
      check_gate_fresh_synced(&self.plane, req.session.tenant_id).await?
    };
    if gate.quota_exceeded {
      return Err(S3Error::new(
        S3ErrCode::QuotaExceeded,
        "tenant storage quota exceeded",
      ));
    }
    let loaded = match req.prefetched_quota {
      Some(prefetched) => prefetched,
      None => {
        self
          .load_quota_cfg_versioned(req.res.resource_id, req.res.incarnation)
          .await?
      }
    };
    let Some((cfg, cfg_ver)) = loaded else {
      return Ok(None);
    };

    let scope_key = QuotaScopeKey {
      tenant_id: req.session.tenant_id,
      bucket_id: req.res.resource_id,
      incarnation: req.res.incarnation,
    };
    let _ = self.quota.sync_cfg_version(scope_key, cfg_ver);
    let needs_prev_size =
      req.versioning == BucketVersioningState::Unversioned && req.known_prev.is_none();
    let (active_cfg_opt, prefetched_prev) = if needs_prev_size && !self.quota.is_seeded(scope_key) {
      let (seeded, prev_cur) = try_join(
        self.ensure_quota_seeded(scope_key, (cfg, cfg_ver)),
        self.load_current_record_only(req.res.resource_id, req.key),
      )
      .await?;
      (seeded, Some(prev_cur.map(|cur| cur.size_byte)))
    } else {
      (
        self.ensure_quota_seeded(scope_key, (cfg, cfg_ver)).await?,
        None,
      )
    };
    let Some((active_cfg, active_ver)) = active_cfg_opt else {
      return Ok(None);
    };

    let (need_bytes, need_objs) = if req.versioning == BucketVersioningState::Unversioned {
      let prev_size = match req.known_prev {
        Some(Some(cur)) => Some(cur.size_byte),
        Some(None) => None,
        None => match prefetched_prev {
          Some(sz) => sz,
          None => self
            .load_current_record_only(req.res.resource_id, req.key)
            .await?
            .map(|cur| cur.size_byte),
        },
      };
      match prev_size {
        Some(old) => (req.new_size.saturating_sub(old), 0),
        None => (req.new_size, 1),
      }
    } else {
      (req.new_size, 1)
    };

    if self.quota.sync_cfg_version(scope_key, active_ver) {
      return Err(S3Error::new(
        S3ErrCode::ServiceUnavailable,
        "bucket quota changed during write",
      ));
    }
    let now_ms = self.quota.lease_spi().now_ms();
    match self
      .quota
      .reserve_write(scope_key, active_cfg, need_bytes, need_objs, now_ms)
      .await
    {
      Ok(token) => Ok(Some(token)),
      Err(err) if err.code() == S3ErrCode::QuotaExceeded && self.quota.is_uncertain(scope_key) => {
        let Some((recheck, recheck_ver)) = self
          .load_quota_cfg_versioned(req.res.resource_id, req.res.incarnation)
          .await?
        else {
          return Ok(None);
        };
        let _ = self.quota.sync_cfg_version(scope_key, recheck_ver);
        let Some((recheck_cfg, _)) = self
          .ensure_quota_seeded(scope_key, (recheck, recheck_ver))
          .await?
        else {
          return Ok(None);
        };
        self.ensure_uncertain_reconciled(scope_key).await?;
        self
          .quota
          .reserve_write(scope_key, recheck_cfg, need_bytes, need_objs, now_ms)
          .await
          .map(Some)
      }
      Err(err) => Err(err),
    }
  }

  /// Records committed write deltas into the usage accumulator (after KV commit).
  pub(crate) fn record_write_usage(&self, commit: WriteUsageCommit<'_>) {
    if !commit.had_quota_guard {
      self.quota.apply_untracked_commit(
        QuotaScopeKey {
          tenant_id: commit.tenant_id,
          bucket_id: commit.res.resource_id,
          incarnation: commit.res.incarnation,
        },
        commit.commit_ts,
        commit.delta.logical_bytes,
        commit.delta.obj_cnt,
      );
    }
    let key = S3UsageBucketKey {
      tenant_id: commit.tenant_id,
      bucket_id: commit.res.resource_id,
      incarnation: commit.res.incarnation,
      hour_ts: S3UsageAccumulator::<S>::hour_bucket(commit.now_ms),
    };
    self.usage.record(
      key,
      S3UsageCounters {
        raw: RawUsageDelta::new(0, 1, commit.delta.logical_bytes)
          .with_io_byte(0, commit.ingress_bytes),
        meta: MetaUsageDelta::new(commit.delta.meta_bytes, 0, 0, commit.delta.obj_cnt),
      },
    );
  }

  /// Records committed read/egress metrics into the usage accumulator.
  pub(crate) fn record_read_usage(
    &self,
    tenant_id: TenantId,
    res: &ResourceRecord,
    egress_bytes: u64,
    now_ms: u64,
  ) {
    let key = S3UsageBucketKey {
      tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
      hour_ts: S3UsageAccumulator::<S>::hour_bucket(now_ms),
    };
    self.usage.record(
      key,
      S3UsageCounters {
        raw: RawUsageDelta::new(1, 0, 0).with_io_byte(egress_bytes, 0),
        meta: MetaUsageDelta::default(),
      },
    );
  }

  /// Updates quota ledger and usage accumulator after committed deletion(s).
  pub(crate) fn record_delete_usage(
    &self,
    tenant_id: TenantId,
    res: &ResourceRecord,
    commit_ts: KeyVersion,
    delta: UsageDeltaSummary,
    now_ms: u64,
  ) {
    let scope_key = QuotaScopeKey {
      tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
    };
    self.quota.apply_delete_commit(
      scope_key,
      Some(commit_ts),
      delta.logical_bytes,
      delta.obj_cnt,
      self.quota.lease_spi().now_ms(),
    );
    let usage_key = S3UsageBucketKey {
      tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
      hour_ts: S3UsageAccumulator::<S>::hour_bucket(now_ms),
    };
    self.usage.record(
      usage_key,
      S3UsageCounters {
        raw: RawUsageDelta::new(0, 1, delta.logical_bytes),
        meta: MetaUsageDelta::new(delta.meta_bytes, 0, 0, delta.obj_cnt),
      },
    );
  }

  /// `GET /{bucket}?quota`
  pub async fn get_bucket_quota(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketQuota",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let cfg = self
      .load_bucket_cfg::<S3BucketQuotaCfg>(res.resource_id, CFG_QUOTA)
      .await?
      .filter(|c| c.incarnation == res.incarnation)
      .unwrap_or(S3BucketQuotaCfg {
        max_logical_bytes: 0,
        max_object_count: 0,
        incarnation: res.incarnation,
      });
    let xml = render_quota_xml(cfg.max_logical_bytes, cfg.max_object_count, res.incarnation);
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  /// `PUT /{bucket}?quota`
  pub async fn put_bucket_quota(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketQuota",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let (max_logical_bytes, max_object_count) = parse_quota_xml(body)?;
    let cfg = S3BucketQuotaCfg {
      max_logical_bytes,
      max_object_count,
      incarnation: res.incarnation,
    };
    self
      .write_bucket_cfg(session, &res, CFG_QUOTA, || Some(icode::encode(&cfg)))
      .await?;
    let scope_key = QuotaScopeKey {
      tenant_id: session.tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
    };
    self.quota.evict_bucket(scope_key);
    Ok(Response::new(StatusCode::OK))
  }

  /// `DELETE /{bucket}?quota`
  pub async fn delete_bucket_quota(
    &self,
    session: &AuthSession,
    bucket: &str,
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketQuota",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    self
      .write_bucket_cfg(session, &res, CFG_QUOTA, || None)
      .await?;
    self.quota.evict_bucket(QuotaScopeKey {
      tenant_id: session.tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
    });
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// `GET /{bucket}?usage`
  pub async fn get_bucket_usage(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketUsage",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let scope_key = QuotaScopeKey {
      tenant_id: session.tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
    };
    if self.quota.is_uncertain(scope_key) {
      self.ensure_uncertain_reconciled(scope_key).await?;
    }
    let (logical_bytes, object_count) = if L::USE_LEASES {
      // Multi-gateway deployments must reflect peer gateway writes, so the
      // local single-node ledger cache cannot be trusted here.
      let (bytes, objs, _) = self.scan_bucket_logical_usage_at(res.resource_id).await?;
      (bytes, objs)
    } else {
      match self.quota.committed_usage(scope_key) {
        Some(pair) => pair,
        None => {
          let (bytes, objs, _) = self.scan_bucket_logical_usage_at(res.resource_id).await?;
          (bytes, objs)
        }
      }
    };
    let (pending_bytes, pending_objs) =
      self
        .usage
        .pending_bucket_delta(session.tenant_id, res.resource_id, res.incarnation);
    let xml = render_bucket_usage_xml(
      bucket,
      res.incarnation,
      logical_bytes,
      object_count,
      pending_bytes,
      pending_objs,
    );
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }
}
