//! Tenant-scoped S3 bucket lifecycle (`ListBuckets`, `CreateBucket`, `HeadBucket`, `DeleteBucket`)
//! and bucket notification configuration (`?notification`).

use core::cell::Cell;

use anydb_obj_s3::{
  BucketNotifyDeclConfig, BucketRegisterCtx, S3BucketAdapter,
  key::{bucket_object_range, cleanup_bucket_key, cleanup_upload_bucket_range},
};
use anydb_rel_sys::ResourceRow;
use anydb_spi_kv::{
  CdcSource, KeyRange, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore, is_valid_s3_bucket_name};
use anydb_spi_rel::{RelErr, RelRow, RelTxn};
use anydb_spi_tenant::{AuthSession, CapMask, EngineHub};
use anydb_spi_type::{DatabaseId, EngineId, ResourceId, SchemaId};
use anydb_tenant::{CAP_TENANT_ADMIN, RESOURCE_ACTIVE, ResourceArgs, ResourceRecord};
use hio::{
  srv::{Response, StatusCode},
  try_join,
};

use crate::{
  auth::{
    CAP_S3_ADMIN, CAP_S3_ALL, CAP_S3_DELETE, CAP_S3_READ, CAP_S3_WRITE, check_gate_fresh_synced,
    now_ms, refresh_tenant_state,
  },
  bucket_cfg::CFG_NOTIFICATION,
  bucket_cleanup::DELETE_BATCH_LIMIT,
  epoch_alloc::begin_locked_txn,
  error::{S3ErrCode, S3Error, S3Result, retry_s3_kv},
  meta::{
    BucketNotificationBinding, DEFAULT_BUCKET_NS, S3Store, bucket_cfg_key, bucket_cfg_range,
    bucket_lifecycle_lock_key, extra_meta_bucket_range, mp_part_bucket_range,
    mp_upload_bucket_range, mp_upload_index_bucket_range, notify_route_key,
    object_version_bucket_range, pack_backref_bucket_range, quota_lease_bucket_range,
    version_list_bucket_range, version_meta_bucket_range,
  },
  policy_eval::CallerSession,
  usage_quota::{QuotaScopeKey, S3QuotaLeaseSpi, S3UsageSink, USAGE_HOUR_MS},
  xml::{BucketXmlEntry, render_list_buckets},
  xml_version::{parse_notification_xml, render_notification_config},
};

/// Bounded retry budget shared by S3 bucket lifecycle KV contention paths.
const BUCKET_LIFECYCLE_RETRIES: usize = 8;

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  async fn check_s3_gate_fresh(&self, tenant_id: anydb_spi_type::TenantId) -> S3Result<()> {
    let gate = match self.plane.check_gate_fresh(tenant_id) {
      Ok(gate) => gate,
      Err(_) => check_gate_fresh_synced(&self.plane, tenant_id).await?,
    };
    if gate.blocks_engine(EngineId::S3) {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "S3 engine disabled or tenant suspended",
      ));
    }
    Ok(())
  }

  async fn ensure_s3_gate(&self, tenant_id: anydb_spi_type::TenantId) -> S3Result<()> {
    refresh_tenant_state(&self.plane, tenant_id).await?;
    self.check_s3_gate_fresh(tenant_id).await
  }

  /// `GET /` — lists all active S3 buckets owned by `session.tenant_id`.
  pub async fn list_buckets(&self, session: &AuthSession) -> S3Result<Response> {
    if !session.cap_mask.contains(CapMask::from_raw(CAP_S3_READ)) {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "principal lacks S3 read capability",
      ));
    }
    self.ensure_s3_gate(session.tenant_id).await?;
    let is_admin = session.cap_mask.raw() & CAP_TENANT_ADMIN != 0;
    let all_resources = self.plane.resources_of(session.tenant_id).await?;
    let mut bucket_li = Vec::new();
    for res in all_resources {
      if res.engine_id != EngineId::S3.get()
        || res.namespace != DEFAULT_BUCKET_NS
        || res.state != RESOURCE_ACTIVE
      {
        continue;
      }
      if !is_admin {
        let Some(rid) = ResourceId::new(res.resource_id) else {
          continue;
        };
        if !self
          .has_bucket_grant(session, rid, CapMask::from_raw(CAP_S3_READ))
          .await?
        {
          continue;
        }
      }
      bucket_li.push(BucketXmlEntry {
        name: res.name,
        created_ms: res.created_ms,
      });
    }
    bucket_li.sort_by(|a, b| a.name.cmp(&b.name));
    let owner_id = format!("tenant-{}", session.tenant_id.get());
    let body = render_list_buckets(&owner_id, &bucket_li);
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(body.into_bytes()),
    )
  }

  /// `PUT /{bucket}` — provisions a new S3 bucket inside `session.tenant_id`.
  pub async fn create_bucket(
    &self,
    session: &AuthSession,
    bucket: &str,
    object_lock_enabled: bool,
  ) -> S3Result<Response> {
    if !session.cap_mask.contains(CapMask::from_raw(CAP_S3_WRITE)) {
      return Err(S3Error::new(
        S3ErrCode::AccessDenied,
        "principal lacks S3 write capability",
      ));
    }
    if !is_valid_s3_bucket_name(bucket) {
      return Err(S3Error::new(
        S3ErrCode::InvalidBucketName,
        "invalid S3 bucket name",
      ));
    }
    // Stage 1: gate check, duplicate check, stale notification cleanup, and provisioning.
    // Retried as one unit so a transient KV error never surfaces as BucketAlreadyOwnedByYou.
    let rec = retry_s3_kv(BUCKET_LIFECYCLE_RETRIES, || async {
      self.ensure_s3_gate(session.tenant_id).await?;
      if self
        .plane
        .resource_by_name(
          session.tenant_id,
          DEFAULT_BUCKET_NS,
          EngineId::S3.get(),
          bucket,
        )
        .await?
        .is_some()
      {
        return Err(S3Error::new(
          S3ErrCode::BucketAlreadyOwnedByYou,
          "bucket already exists in tenant",
        ));
      }
      let route_key = notify_route_key(bucket, session.tenant_id.get());
      if let Some(raw) = self.plane.store().get(&route_key, None, None).await? {
        let old_bytes = <[u8; 8]>::try_from(raw.as_slice())
          .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt notification route"))?;
        self
          .cleanup_notifications_for_bucket(u64::from_be_bytes(old_bytes))
          .await?;
      }
      let hub = EngineHub::new(S3BucketAdapter);
      self
        .plane
        .provision_resource(
          &hub,
          &ResourceArgs {
            caller: session,
            namespace: DEFAULT_BUCKET_NS,
            engine_id: EngineId::S3,
            name: bucket,
            config: b"s3v1",
            password: None,
          },
        )
        .await
        .map_err(S3Error::from)
    })
    .await?;

    let (grant_caller, grant_cap) = if session.cap_mask.raw() & CAP_TENANT_ADMIN != 0 {
      (
        session.clone(),
        CapMask::from_raw(CAP_S3_ALL | CAP_TENANT_ADMIN),
      )
    } else {
      let mut proxy = session.clone();
      proxy.cap_mask = session.cap_mask.union(CapMask::from_raw(CAP_TENANT_ADMIN));
      (proxy, session.cap_mask)
    };
    // Stage 2: grant creation is idempotent through GrantRow::lookup, so retry it alone.
    retry_s3_kv(BUCKET_LIFECYCLE_RETRIES, || async {
      self
        .plane
        .create_grant(
          &grant_caller,
          rec.resource_id,
          session.principal_id.get(),
          grant_cap,
        )
        .await
        .map(|_| ())
        .map_err(S3Error::from)
    })
    .await?;

    if object_lock_enabled {
      // Stage 3: object lock configuration is idempotent and retried on its own.
      retry_s3_kv(BUCKET_LIFECYCLE_RETRIES, || async {
        self.init_object_lock_bucket_cfgs(session, &rec).await
      })
      .await?;
    }

    Ok(Response::new(StatusCode::OK).header("location", format!("/{bucket}")))
  }

  /// `HEAD /{bucket}` — checks bucket existence and read authorization.
  /// `HEAD /{bucket}` — authorizes bucket access for `caller` without disclosing missing buckets across tenants.
  pub(crate) async fn head_bucket_caller(
    &self,
    caller: CallerSession<'_>,
    bucket: &str,
  ) -> S3Result<Response> {
    let _res = self
      .authorize_bucket_action_caller(
        caller,
        bucket,
        "s3:ListBucket",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// `HEAD /{bucket}` — authorizes bucket access without disclosing missing buckets across tenants.
  pub async fn head_bucket(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    self
      .head_bucket_caller(CallerSession::signed(session), bucket)
      .await
  }

  /// Recheck the authorized instance after acquiring its lifecycle lock.
  /// A transaction opened before waiting for the lock can have a stale snapshot.
  pub(crate) async fn check_locked_bucket(
    &self,
    session: &AuthSession,
    expected: &ResourceRecord,
  ) -> S3Result<()> {
    if self
      .plane
      .get_resource(session.tenant_id, expected.resource_id)
      .await?
      .is_some_and(|row| {
        row.incarnation == expected.incarnation
          && row.engine_id == expected.engine_id
          && row.namespace == expected.namespace
          && row.name == expected.name
      })
    {
      return Ok(());
    }
    Err(S3Error::new(
      S3ErrCode::NoSuchBucket,
      "bucket instance no longer active",
    ))
  }

  /// `DELETE /{bucket}` — atomically fences concurrent writers, retires bucket, and drains all uploads/parts.
  pub async fn delete_bucket(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    let kv = self.plane.store();
    // Retry the whole fence-and-retire section: every attempt reopens the lock transaction,
    // rolls it back on failure, and returns it held across synchronous post-retire cleanup.
    let (res, lock_txn) = retry_s3_kv(BUCKET_LIFECYCLE_RETRIES, || async {
      let initial_res = self
        .authorize_bucket_action(
          session,
          bucket,
          "s3:DeleteBucket",
          CapMask::from_raw(CAP_S3_DELETE),
        )
        .await?;
      let lock_key = bucket_lifecycle_lock_key(initial_res.resource_id);
      let mut lock_txn = kv.begin(None).await?;
      if let Err(err) = lock_txn
        .lock_keys(
          &[lock_key.as_slice()],
          LockMode::Exclusive,
          LockWaitPolicy::Block,
          None,
        )
        .await
      {
        let _ = lock_txn.rollback().await;
        return Err(S3Error::from(err));
      }

      let retire_res: S3Result<anydb_tenant::ResourceRecord> = async {
        let res = self
          .authorize_bucket_action(
            session,
            bucket,
            "s3:DeleteBucket",
            CapMask::from_raw(CAP_S3_DELETE),
          )
          .await?;
        if res.resource_id != initial_res.resource_id || res.incarnation != initial_res.incarnation
        {
          return Err(S3Error::new(
            S3ErrCode::NoSuchBucket,
            "bucket instance changed while waiting for deletion",
          ));
        }
        let (obj_s, obj_e) = bucket_object_range(res.resource_id);
        let (ex_s, ex_e) = extra_meta_bucket_range(res.resource_id);
        let (vm_s, vm_e) = version_meta_bucket_range(res.resource_id);
        let (vl_s, vl_e) = version_list_bucket_range(res.resource_id);
        let r_obj = KeyRange::forward(obj_s, obj_e, 1);
        let r_ex = KeyRange::forward(ex_s, ex_e, 1);
        let r_vm = KeyRange::forward(vm_s, vm_e, 1);
        let r_vl = KeyRange::forward(vl_s, vl_e, 1);
        let ((obj_pairs, ex_pairs), (vm_pairs, vl_pairs)) = try_join(
          try_join(kv.scan(&r_obj, None, None), kv.scan(&r_ex, None, None)),
          try_join(kv.scan(&r_vm, None, None), kv.scan(&r_vl, None, None)),
        )
        .await?;
        if !obj_pairs.is_empty()
          || !ex_pairs.is_empty()
          || !vm_pairs.is_empty()
          || !vl_pairs.is_empty()
        {
          return Err(S3Error::new(
            S3ErrCode::BucketNotEmpty,
            "the bucket you tried to delete is not empty",
          ));
        }
        self
          .plane
          .retire_resource(
            &EngineHub::new(S3BucketAdapter),
            session,
            res.resource_id,
            false,
          )
          .await?;
        Ok(res)
      }
      .await;
      match retire_res {
        Ok(res) => Ok((res, lock_txn)),
        Err(err) => {
          let _ = lock_txn.rollback().await;
          Err(err)
        }
      }
    })
    .await?;

    // Hold `lock_txn` across post-retire inspection/cleanup so a background sweep
    // using `LockWaitPolicy::NoWait` skips this bucket instead of racing on it.
    let cleanup_res = self.finish_delete_bucket_cleanup(res.resource_id).await;
    let _ = lock_txn.rollback().await;
    if let Err(err) = cleanup_res {
      log::warn!(
        "post-retire cleanup deferred for bucket {}: {}",
        res.resource_id,
        err.message()
      );
    }

    self.quota.evict_bucket(QuotaScopeKey {
      tenant_id: session.tenant_id,
      bucket_id: res.resource_id,
      incarnation: res.incarnation,
    });
    self.evict_policy_cache(res.resource_id);
    let _ = self.usage.flush();
    self.usage.sink().on_bucket_retired(
      session.tenant_id,
      res.resource_id,
      res.incarnation,
      now_ms() / USAGE_HOUR_MS,
    );
    Ok(Response::new(StatusCode::NO_CONTENT))
  }

  /// Completes post-retire cleanup for `DELETE /{bucket}` under the exclusive lifecycle lock.
  ///
  /// When `bucket_cfg`, `mp_upload`, and `mp_part` are all empty alongside the already-verified
  /// `BucketNotEmpty` ranges, leaves `cleanup_bucket_key` for background sweeping and returns
  /// immediately without blocking on empty-prefix scans or a marker-delete write transaction.
  async fn finish_delete_bucket_cleanup(&self, bucket_id: u64) -> S3Result<()> {
    let kv = self.plane.store();
    let (cfg_s, cfg_e) = bucket_cfg_range(bucket_id);
    let (up_s, up_e) = mp_upload_bucket_range(bucket_id);
    let (part_s, part_e) = mp_part_bucket_range(bucket_id);
    let r_cfg = KeyRange::forward(cfg_s, cfg_e, DELETE_BATCH_LIMIT);
    let r_up = KeyRange::forward(up_s, up_e, 1);
    let r_part = KeyRange::forward(part_s, part_e, 1);
    let ((cfg_pairs, up_pairs), part_pairs) = try_join(
      try_join(kv.scan(&r_cfg, None, None), kv.scan(&r_up, None, None)),
      kv.scan(&r_part, None, None),
    )
    .await?;
    if cfg_pairs.is_empty() && up_pairs.is_empty() && part_pairs.is_empty() {
      return Ok(());
    }
    let no_stop = || false;
    let unlimited = Cell::new(None);
    let _ = self
      .clean_bucket_cfg_pairs(bucket_id, cfg_pairs, &no_stop, &unlimited)
      .await?;
    if !up_pairs.is_empty() {
      let _ = self
        .delete_range_in_batches_with_stop(mp_upload_bucket_range(bucket_id), &no_stop, &unlimited)
        .await?;
    }
    if !part_pairs.is_empty() {
      let _ = self
        .drain_parts(bucket_id, None, &no_stop, &unlimited)
        .await?;
    }
    let (ov_s, ov_e) = object_version_bucket_range(bucket_id);
    let (pb_s, pb_e) = pack_backref_bucket_range(bucket_id);
    let (ui_s, ui_e) = mp_upload_index_bucket_range(bucket_id);
    let (ql_s, ql_e) = quota_lease_bucket_range(bucket_id);
    let (cu_s, cu_e) = cleanup_upload_bucket_range(bucket_id);
    let r_ov = KeyRange::forward(ov_s, ov_e, 1);
    let r_pb = KeyRange::forward(pb_s, pb_e, 1);
    let r_ui = KeyRange::forward(ui_s, ui_e, 1);
    let r_ql = KeyRange::forward(ql_s, ql_e, 1);
    let r_cu = KeyRange::forward(cu_s, cu_e, 1);
    let (((ov_p, pb_p), (ui_p, ql_p)), cu_p) = try_join(
      try_join(
        try_join(kv.scan(&r_ov, None, None), kv.scan(&r_pb, None, None)),
        try_join(kv.scan(&r_ui, None, None), kv.scan(&r_ql, None, None)),
      ),
      kv.scan(&r_cu, None, None),
    )
    .await?;
    if !ov_p.is_empty() {
      let _ = self
        .drain_retired_bucket_objects(bucket_id, &no_stop, &unlimited)
        .await?;
    }
    for (present, range) in [
      (!pb_p.is_empty(), pack_backref_bucket_range(bucket_id)),
      (!ui_p.is_empty(), mp_upload_index_bucket_range(bucket_id)),
      (!ql_p.is_empty(), quota_lease_bucket_range(bucket_id)),
      (!cu_p.is_empty(), cleanup_upload_bucket_range(bucket_id)),
    ] {
      if present {
        let _ = self
          .delete_range_in_batches_with_stop(range, &no_stop, &unlimited)
          .await?;
      }
    }
    self
      .delete_cleanup_marker(&cleanup_bucket_key(bucket_id))
      .await
  }

  /// `GET /{bucket}?notification` — returns configured bucket notification declarations as XML.
  pub async fn get_notification(&self, session: &AuthSession, bucket: &str) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:GetBucketNotification",
        CapMask::from_raw(CAP_S3_READ),
      )
      .await?;
    let decl_li = self
      .load_bucket_cfg::<BucketNotificationBinding>(res.resource_id, CFG_NOTIFICATION)
      .await?
      .map_or_else(Vec::new, |binding| binding.decl_li);
    let xml = render_notification_config(&decl_li);
    Ok(
      Response::new(StatusCode::OK)
        .header("content-type", "application/xml")
        .body(xml.into_bytes()),
    )
  }

  /// `PUT /{bucket}?notification` — projects XML notification rules into `trigger_rule` (table 7).
  pub async fn put_notification(
    &self,
    session: &AuthSession,
    bucket: &str,
    body: &[u8],
  ) -> S3Result<Response> {
    let res = self
      .authorize_bucket_action(
        session,
        bucket,
        "s3:PutBucketNotification",
        CapMask::from_raw(CAP_S3_ADMIN),
      )
      .await?;
    let cfg = parse_notification_xml(bucket, body)?;
    self.register_notifications(session, &res, &cfg).await?;
    Ok(Response::new(StatusCode::OK))
  }

  /// Registers bucket notification rules and binds their ids to the bucket instance.
  pub(crate) async fn register_notifications(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    cfg: &BucketNotifyDeclConfig,
  ) -> S3Result<()> {
    let lock_key = bucket_lifecycle_lock_key(res.resource_id);
    let lock_txn = begin_locked_txn(self.plane.store(), &[], &[lock_key.as_slice()]).await?;
    if let Err(err) = self.check_locked_bucket(session, res).await {
      let _ = lock_txn.rollback().await;
      return Err(err);
    }
    let result = self.write_notification_binding(session, res, cfg).await;
    let _ = lock_txn.rollback().await;
    result?;
    let _ = self.plane.load_tenant(session.tenant_id).await?;
    refresh_tenant_state(&self.plane, session.tenant_id).await?;
    Ok(())
  }

  async fn write_notification_binding(
    &self,
    session: &AuthSession,
    res: &ResourceRecord,
    cfg: &BucketNotifyDeclConfig,
  ) -> S3Result<()> {
    const NOTIFICATION_CONFLICT_RETRIES: u8 = 31;
    let cfg_key = bucket_cfg_key(res.resource_id, CFG_NOTIFICATION);
    let tenant_id = session.tenant_id.get();
    let route_key = notify_route_key(&cfg.bucket, tenant_id);
    let mut retries = NOTIFICATION_CONFLICT_RETRIES;
    loop {
      let mut txn = self
        .plane
        .rel()
        .begin(
          session.tenant_id,
          DatabaseId::new(0),
          SchemaId::new(0),
          ResourceRow::TABLE,
        )
        .await?;
      let owned_ids = match txn.get_raw(&cfg_key).await? {
        Some(raw) => {
          let binding: BucketNotificationBinding = icode::decode(&raw)
            .map_err(|_| S3Error::new(S3ErrCode::InternalError, "corrupt notification binding"))?;
          binding.rule_ids
        }
        None => Vec::new(),
      };
      let ctx = BucketRegisterCtx {
        caller: session,
        owner: session.tenant_id,
        namespace: DEFAULT_BUCKET_NS,
        now_ms: now_ms(),
      };
      let rule_li = cfg
        .register_for_bucket(
          self.plane.rel(),
          &mut txn,
          &ctx,
          (res.resource_id, res.incarnation),
          &owned_ids,
        )
        .await?;
      let binding = BucketNotificationBinding {
        tenant_id,
        bucket: cfg.bucket.clone(),
        rule_ids: rule_li.iter().map(|rule| rule.rule_id).collect(),
        decl_li: cfg.rule_li.clone(),
      };
      txn.put_raw_cond(cfg_key.clone(), icode::encode(&binding), WriteCond::None)?;
      let has_rules = !rule_li.is_empty();
      if has_rules {
        txn.put_raw_cond(
          route_key.clone(),
          res.resource_id.to_be_bytes().to_vec(),
          WriteCond::None,
        )?;
      }
      match txn.commit().await {
        Ok(_) => {
          if !has_rules {
            self
              .delete_key_if_value(&route_key, &res.resource_id.to_be_bytes())
              .await?;
          }
          return Ok(());
        }
        Err(RelErr::Kv(kv_err)) if matches!(*kv_err, KvErr::Conflict) && retries > 0 => {
          retries -= 1;
        }
        Err(err) => return Err(err.into()),
      }
    }
  }
}
