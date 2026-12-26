//! Multi-engine resource directory, principals, credentials, and grants over R03 tables.

mod principal;

use core::{future::poll_fn, pin::pin, task::Poll};

use anydb_rel_sys::{
  GlobalNameRow, GlobalNameRowKey, GlobalRouteRow, GlobalRouteRowKey, PrincipalRow,
  PrincipalRowKey, ResourceRow, ResourceRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KvErr, KvStore, WriteCond};
use anydb_spi_rel::{
  PutMode, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder, RowBytes,
  RowRange, ShardKey,
};
use anydb_spi_tenant::{
  AuthSession, CredentialMode, EngineChain, EngineHub, ProvisionReq, RetireReq, TenantErr,
};
use anydb_spi_type::{EngineId, ResourceId, RowScratch, TenantId};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  key::{
    ALLOC_CREDENTIAL, ALLOC_RESOURCE, GLOBAL_NAME_KIND_INC, ROUTE_KIND_RESOURCE_OWNER,
    decode_quota_cnt, decode_row_bytes, insert_only, resource_quota_key,
  },
  model::{
    CAP_TENANT_ADMIN, CredentialRecord, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RETIRED,
    RESOURCE_RETIRING, ResourceRecord, TenantMeta,
  },
  plane::{TenantPlane, now_ms, resource_owner_route_key},
};

pub(crate) const GLOBAL_NAME_KIND_RES_CRED: u8 = 2;
const QUOTA_RETRY_LIMIT: usize = 4;
/// Maximum number of `ResourceRow` entries scanned per bounded recovery page (`IF110`).
pub const RESOURCE_RECOVERY_PAGE_LIMIT: usize = 64;

fn retiring_name(raw_name: &str, resource_id: u64) -> String {
  let suffix = format!("#retiring:{resource_id}");
  if raw_name.ends_with(&suffix) {
    raw_name.to_owned()
  } else {
    format!("{raw_name}{suffix}")
  }
}

fn retired_name(raw_name: &str, resource_id: u64) -> String {
  let retiring_suffix = format!("#retiring:{resource_id}");
  let retired_suffix = format!("#retired:{resource_id}");
  if raw_name.ends_with(&retired_suffix) {
    raw_name.to_owned()
  } else if let Some(base) = raw_name.strip_suffix(&retiring_suffix) {
    format!("{base}{retired_suffix}")
  } else {
    format!("{raw_name}{retired_suffix}")
  }
}

/// Arguments of one cross-engine resource provision request.
pub struct ResourceArgs<'a> {
  /// Calling authenticated session.
  pub caller: &'a AuthSession,
  /// Logical namespace inside the tenant.
  pub namespace: &'a str,
  /// Target engine id.
  pub engine_id: EngineId,
  /// Engine-local resource name.
  pub name: &'a str,
  /// Raw versioned configuration bytes.
  pub config: &'a [u8],
  /// Optional initial credential password.
  pub password: Option<&'a [u8]>,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  pub(crate) async fn resource_credential_id(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
  ) -> Result<Option<u64>> {
    let txn = self.begin_rel(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let row = GlobalNameRow::get(
      &txn,
      &GlobalNameRowKey {
        kind: GLOBAL_NAME_KIND_RES_CRED,
        engine_id: 0,
        name: format!("{}:{}", tenant_id.get(), resource_id),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.map(|r| r.subject_id))
  }

  /// Provisions one logical resource through the static engine hub with atomic quota reservation.
  pub async fn provision_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    args: &ResourceArgs<'_>,
  ) -> Result<ResourceRecord> {
    let tenant_id = args.caller.tenant_id;
    if self
      .load_gate(tenant_id)
      .await?
      .blocks_engine(args.engine_id)
    {
      return Err(Error::GateBlocked);
    }
    if !hub.is_registered(args.engine_id) {
      return Err(Error::Spi(TenantErr::EngineNotRegistered));
    }
    hub.validate_resource_name(args.engine_id, args.name)?;
    let config = hub.parse_config(args.engine_id, args.config)?;
    let mode = hub.credential_mode(args.engine_id)?;
    let encoded_cred = match (mode, args.password) {
      (CredentialMode::None, Some(_)) | (CredentialMode::Required, None) => {
        return Err(Error::Spi(TenantErr::InvalidCredential));
      }
      (_, Some(password)) => Some(hub.encode_credential(args.engine_id, 1, password)?),
      (_, None) => None,
    };
    if encoded_cred.is_some() && (args.caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0) {
      return Err(Error::PermissionDenied);
    }

    let resource_id_raw = self.alloc_global_u8(ALLOC_RESOURCE).await?;
    let resource_id = ResourceId::new(resource_id_raw)
      .ok_or(Error::InvalidRow("allocated resource id overflow"))?;
    let cred_id = if encoded_cred.is_some() {
      Some(self.alloc_global_u8(ALLOC_CREDENTIAL).await?)
    } else {
      None
    };

    let inc_name = format!("{}:{}:{}", tenant_id.get(), args.namespace, args.name);
    let qkey = resource_quota_key(tenant_id);
    let mut incarnation = 1u64;
    let mut cred_owner_key: Option<String> = None;
    let mut prov_record: Option<ResourceRecord> = None;

    for attempt in 0..QUOTA_RETRY_LIMIT {
      let mut txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
      let Some(meta_row) = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: tenant_id.get(),
        },
      )
      .await?
      else {
        txn.rollback().await?;
        return Err(Error::NotFound);
      };
      let meta = TenantMeta::from_row(meta_row);
      if meta.gate().blocks_engine(args.engine_id) {
        txn.rollback().await?;
        return Err(Error::GateBlocked);
      }

      let raw_used = txn.get_raw(&qkey).await?;
      let used = decode_quota_cnt(raw_used.as_deref())?;
      if meta.resource_limit > 0 && used >= u64::from(meta.resource_limit) {
        txn.rollback().await?;
        return Err(Error::Spi(TenantErr::QuotaExceeded));
      }
      let next_used = used.saturating_add(1).to_be_bytes().to_vec();
      let qcond = if raw_used.is_some() {
        WriteCond::IfPresent
      } else {
        WriteCond::IfAbsent
      };
      txn.put_raw_cond(qkey.clone(), next_used, qcond)?;

      if encoded_cred.is_some() {
        let pname = PrincipalRow::get(
          &txn,
          &PrincipalRowKey {
            tenant_id: tenant_id.get(),
            principal_id: args.caller.principal_id.get(),
          },
        )
        .await?
        .map_or_else(
          || format!("p{}", args.caller.principal_id.get()),
          |principal| principal.name,
        );
        cred_owner_key = Some(pname);
      }

      let inc_key = GlobalNameRowKey {
        kind: GLOBAL_NAME_KIND_INC,
        engine_id: args.engine_id.get(),
        name: inc_name.clone(),
      };
      incarnation = GlobalNameRow::get(&txn, &inc_key)
        .await?
        .map_or(1, |row| row.subject_id.saturating_add(1));
      GlobalNameRow::put(
        &mut txn,
        &GlobalNameRow {
          kind: GLOBAL_NAME_KIND_INC,
          engine_id: args.engine_id.get(),
          name: inc_name.clone(),
          tenant_id: tenant_id.get(),
          subject_id: incarnation,
        },
      )
      .await?;

      let ts = now_ms();
      let pending = ResourceRecord {
        resource_id: resource_id_raw,
        tenant_id: tenant_id.get(),
        namespace: args.namespace.to_owned(),
        engine_id: args.engine_id.get(),
        name: args.name.to_owned(),
        state: RESOURCE_PROVISIONING,
        incarnation,
        config: config.clone(),
        credential_id: cred_id,
        created_ms: ts,
        updated_ms: ts,
      };
      insert_only(&mut txn, &pending.to_row()).await?;
      match txn.commit().await {
        Ok(_) => {
          prov_record = Some(pending);
          break;
        }
        Err(anydb_spi_rel::RelErr::Kv(ref kv))
          if matches!(**kv, KvErr::Conflict) && attempt + 1 < QUOTA_RETRY_LIMIT =>
        {
          continue;
        }
        Err(err) => return Err(Error::from(err)),
      }
    }
    let Some(mut record) = prov_record else {
      return Err(Error::Conflict);
    };

    let req = ProvisionReq {
      tenant_id,
      resource_id,
      incarnation,
      namespace: args.namespace,
      name: args.name,
      config: &config,
      password: args.password,
      caller_principal: args.caller.principal_id,
    };
    if let Err(err) = hub.provision(args.engine_id, &req).await {
      let _ = self
        .cleanup_incomplete_resource(hub, tenant_id, args.engine_id, resource_id_raw, incarnation)
        .await?;
      return Err(Error::Spi(err));
    }

    let publish_res = self
      .publish_provisioned_resource(
        tenant_id,
        args.caller.principal_id.get(),
        &mut record,
        encoded_cred.as_ref().zip(cred_owner_key),
      )
      .await;
    match publish_res {
      Ok(()) => Ok(record),
      Err(err) => {
        if let Some(current) = self
          .read_raw_resource_row(tenant_id, resource_id_raw)
          .await?
        {
          if current.incarnation == incarnation && current.state == RESOURCE_ACTIVE {
            let cred_id = if record.credential_id.is_some() {
              self
                .resource_credential_id(tenant_id, resource_id_raw)
                .await?
            } else {
              None
            };
            return Ok(ResourceRecord::from_row(current, cred_id));
          }
          if current.incarnation != incarnation || current.state == RESOURCE_RETIRED {
            return Err(err);
          }
        } else {
          return Err(err);
        }
        let _ = self
          .cleanup_incomplete_resource(hub, tenant_id, args.engine_id, resource_id_raw, incarnation)
          .await?;
        Err(err)
      }
    }
  }

  async fn read_raw_resource_row(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
  ) -> Result<Option<ResourceRow>> {
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let row = ResourceRow::get(
      &txn,
      &ResourceRowKey {
        tenant_id: tenant_id.get(),
        resource_id,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row)
  }

  async fn put_resource_update(
    &self,
    txn: &mut anydb_store::KvRelTxn<S>,
    row: &ResourceRow,
  ) -> Result<()> {
    let key = row.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let mut encoded = Vec::new();
    let mut builder = RowBuilder::new(&mut encoded);
    row.encode(&mut builder)?;
    txn
      .put(
        ResourceRow::TABLE,
        &shard,
        RowBytes::new(handle.as_slice(), &encoded),
        PutMode::Update,
      )
      .await?;
    Ok(())
  }

  async fn publish_provisioned_resource(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    record: &mut ResourceRecord,
    cred: Option<(&anydb_spi_tenant::CredentialPayload, String)>,
  ) -> Result<()> {
    let mut txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id: record.resource_id,
    };
    let Some(current) = ResourceRow::get(&txn, &key).await? else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    if current.state != RESOURCE_PROVISIONING || current.incarnation != record.incarnation {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }

    let ts = now_ms();
    record.state = RESOURCE_ACTIVE;
    record.updated_ms = ts;
    self.put_resource_update(&mut txn, &record.to_row()).await?;

    insert_only(
      &mut txn,
      &GlobalRouteRow {
        route_key: resource_owner_route_key(record.resource_id),
        tenant_id: tenant_id.get(),
        engine_id: record.engine_id,
        resource_id: record.resource_id,
        kind: ROUTE_KIND_RESOURCE_OWNER,
      },
    )
    .await?;

    if let (Some(cid), Some((payload, owner_key))) = (record.credential_id, cred) {
      let cred_rec = CredentialRecord {
        credential_id: cid,
        tenant_id: tenant_id.get(),
        principal_id,
        engine_id: record.engine_id,
        kind: payload.kind,
        secret: payload.bytes.clone(),
        enabled: true,
        created_ms: ts,
      };
      insert_only(&mut txn, &cred_rec.to_row(owner_key)).await?;
      GlobalNameRow::put(
        &mut txn,
        &GlobalNameRow {
          kind: GLOBAL_NAME_KIND_RES_CRED,
          engine_id: 0,
          name: format!("{}:{}", tenant_id.get(), record.resource_id),
          tenant_id: tenant_id.get(),
          subject_id: cid,
        },
      )
      .await?;
    }
    txn.commit().await?;
    Ok(())
  }

  async fn decrement_resource_quota(
    &self,
    txn: &mut anydb_store::KvRelTxn<S>,
    tenant_id: TenantId,
  ) -> Result<()> {
    let qkey = resource_quota_key(tenant_id);
    if let Some(raw_used) = txn.get_raw(&qkey).await? {
      let used = decode_quota_cnt(Some(&raw_used))?;
      let next_used = used
        .checked_sub(1)
        .ok_or(Error::InvalidRow("resource quota underflow"))?
        .to_be_bytes()
        .to_vec();
      txn.put_raw_cond(qkey, next_used, WriteCond::IfPresent)?;
    }
    Ok(())
  }

  pub(crate) async fn cleanup_incomplete_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    engine_id: EngineId,
    resource_id_raw: u64,
    incarnation: u64,
  ) -> Result<bool> {
    let res_id = ResourceId::new(resource_id_raw).ok_or(Error::InvalidRow("zero resource id"))?;
    let key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id: resource_id_raw,
    };

    let mut claim_txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let Some(mut row) = ResourceRow::get(&claim_txn, &key).await? else {
      claim_txn.rollback().await?;
      return Ok(false);
    };
    if row.resource_id != resource_id_raw
      || row.tenant_id != tenant_id.get()
      || row.engine_id != engine_id.get()
      || row.incarnation != incarnation
      || !matches!(row.state, RESOURCE_PROVISIONING | RESOURCE_RETIRING)
    {
      claim_txn.rollback().await?;
      return Ok(false);
    }
    if row.state == RESOURCE_PROVISIONING {
      row.state = RESOURCE_RETIRING;
      row.name = retiring_name(&row.name, row.resource_id);
      row.retired_ms = None;
      self.put_resource_update(&mut claim_txn, &row).await?;
      match claim_txn.commit().await {
        Ok(_) => {}
        Err(anydb_spi_rel::RelErr::Kv(ref kv))
          if matches!(**kv, KvErr::Conflict | KvErr::AlreadyExists) =>
        {
          let Some(curr) = self
            .read_raw_resource_row(tenant_id, resource_id_raw)
            .await?
          else {
            return Ok(false);
          };
          if curr.resource_id != resource_id_raw
            || curr.tenant_id != tenant_id.get()
            || curr.engine_id != engine_id.get()
            || curr.incarnation != incarnation
            || !matches!(curr.state, RESOURCE_RETIRING)
          {
            return Ok(false);
          }
        }
        Err(err) => return Err(Error::from(err)),
      }
    } else {
      claim_txn.rollback().await?;
    }

    let retire_res = hub
      .retire(
        engine_id,
        &RetireReq {
          tenant_id,
          resource_id: res_id,
          incarnation,
          force: true,
        },
      )
      .await;
    match retire_res {
      Ok(()) | Err(TenantErr::NotFound) => {
        let mut ftxn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
        let Some(mut curr) = ResourceRow::get(&ftxn, &key).await? else {
          ftxn.rollback().await?;
          return Ok(false);
        };
        if curr.resource_id != resource_id_raw
          || curr.tenant_id != tenant_id.get()
          || curr.engine_id != engine_id.get()
          || curr.incarnation != incarnation
          || curr.state != RESOURCE_RETIRING
        {
          ftxn.rollback().await?;
          return Ok(false);
        }
        curr.state = RESOURCE_RETIRED;
        curr.name = retired_name(&curr.name, curr.resource_id);
        curr.retired_ms = Some(now_ms());
        self.put_resource_update(&mut ftxn, &curr).await?;
        let route_key = GlobalRouteRowKey {
          route_key: resource_owner_route_key(resource_id_raw),
        };
        if let Some(route) = GlobalRouteRow::get(&ftxn, &route_key).await?
          && route.tenant_id == tenant_id.get()
          && route.resource_id == resource_id_raw
        {
          GlobalRouteRow::remove(&mut ftxn, &route_key).await?;
        }
        self.decrement_resource_quota(&mut ftxn, tenant_id).await?;
        ftxn.commit().await?;
        Ok(true)
      }
      Err(err) => Err(Error::Spi(err)),
    }
  }

  /// Retires one resource by two-phase catalog transition and idempotent quota release.
  pub async fn retire_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    caller: &AuthSession,
    resource_id: u64,
    cascade: bool,
  ) -> Result<ResourceRecord> {
    let key = ResourceRowKey {
      tenant_id: caller.tenant_id.get(),
      resource_id,
    };
    let rtxn = self.begin_rel(caller.tenant_id, ResourceRow::TABLE).await?;
    let initial = ResourceRow::get(&rtxn, &key).await?;
    rtxn.rollback().await?;
    let mut row = initial.ok_or(Error::NotFound)?;
    if row.tenant_id != caller.tenant_id.get() {
      return Err(Error::PermissionDenied);
    }
    if row.state == RESOURCE_PROVISIONING {
      return Err(Error::NotFound);
    }
    if row.state == RESOURCE_RETIRED {
      return Ok(ResourceRecord::from_row(row, None));
    }

    let was_retiring = row.state == RESOURCE_RETIRING;
    if row.state == RESOURCE_ACTIVE {
      let mut txn = self.begin_rel(caller.tenant_id, ResourceRow::TABLE).await?;
      let Some(mut current) = ResourceRow::get(&txn, &key).await? else {
        txn.rollback().await?;
        return Err(Error::NotFound);
      };
      if current.state == RESOURCE_RETIRED {
        txn.rollback().await?;
        return Ok(ResourceRecord::from_row(current, None));
      }
      if current.state == RESOURCE_PROVISIONING {
        txn.rollback().await?;
        return Err(Error::NotFound);
      }
      if current.state == RESOURCE_ACTIVE {
        current.state = RESOURCE_RETIRING;
        current.name = retiring_name(&current.name, current.resource_id);
        current.retired_ms = None;
        self.put_resource_update(&mut txn, &current).await?;
      }
      let route_key = GlobalRouteRowKey {
        route_key: resource_owner_route_key(resource_id),
      };
      if GlobalRouteRow::get(&txn, &route_key).await?.is_some() {
        GlobalRouteRow::remove(&mut txn, &route_key).await?;
      }
      txn.commit().await?;
      row = current;
    }

    let res_id = ResourceId::new(resource_id).ok_or(Error::InvalidRow("zero resource id"))?;
    let retire_res = hub
      .retire(
        EngineId::new(row.engine_id),
        &RetireReq {
          tenant_id: caller.tenant_id,
          resource_id: res_id,
          incarnation: row.incarnation,
          force: cascade,
        },
      )
      .await;
    match retire_res {
      Ok(()) => {}
      Err(TenantErr::NotFound) if was_retiring => {}
      Err(err) => return Err(Error::Spi(err)),
    }

    let mut ftxn = self.begin_rel(caller.tenant_id, ResourceRow::TABLE).await?;
    let Some(mut current) = ResourceRow::get(&ftxn, &key).await? else {
      ftxn.rollback().await?;
      return Err(Error::NotFound);
    };
    if current.state == RESOURCE_RETIRED {
      ftxn.rollback().await?;
      return Ok(ResourceRecord::from_row(current, None));
    }
    if current.state != RESOURCE_RETIRING || current.incarnation != row.incarnation {
      ftxn.rollback().await?;
      return Err(Error::Conflict);
    }
    current.state = RESOURCE_RETIRED;
    current.name = retired_name(&current.name, current.resource_id);
    current.retired_ms = Some(now_ms());
    self.put_resource_update(&mut ftxn, &current).await?;
    self
      .decrement_resource_quota(&mut ftxn, caller.tenant_id)
      .await?;
    ftxn.commit().await?;
    Ok(ResourceRecord::from_row(current, None))
  }

  pub(crate) async fn scan_resource_page(
    &self,
    tenant_id: TenantId,
    start: &[u8],
  ) -> Result<(Vec<ResourceRow>, Option<Vec<u8>>)> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let range = RowRange::forward(
      shard,
      start.to_vec(),
      Vec::new(),
      RESOURCE_RECOVERY_PAGE_LIMIT,
    );
    let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut rows = Vec::new();
    let mut last_resource_id = 0u64;
    while rows.len() < RESOURCE_RECOVERY_PAGE_LIMIT
      && scan
        .next_batch(&mut batch, RESOURCE_RECOVERY_PAGE_LIMIT - rows.len())
        .await?
        > 0
    {
      for raw in batch.iter() {
        let row: ResourceRow = decode_row_bytes(raw.val, &mut scratch)?;
        last_resource_id = row.resource_id;
        rows.push(row);
      }
    }
    txn.rollback().await?;
    let next_start = if rows.len() < RESOURCE_RECOVERY_PAGE_LIMIT {
      None
    } else {
      last_resource_id.checked_add(1).map(|next_id| {
        ResourceRowKey {
          tenant_id: tenant_id.get(),
          resource_id: next_id,
        }
        .to_handle()
        .into_vec()
      })
    };
    Ok((rows, next_start))
  }

  /// Lists resources belonging to `tenant_id` that are not yet retired
  /// (active, provisioning, or retiring).
  pub async fn pending_retire_resources_of(
    &self,
    tenant_id: TenantId,
  ) -> Result<Vec<ResourceRecord>> {
    let mut start = Vec::new();
    let mut out = Vec::new();
    loop {
      let (rows, next_start) = self.scan_resource_page(tenant_id, &start).await?;
      for row in rows {
        if row.state != RESOURCE_RETIRED {
          out.push(ResourceRecord::from_row(row, None));
        }
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    Ok(out)
  }

  /// Recovers interrupted resource provisioning or retirement records for `tenant_id`
  /// in bounded `ResourceRowKey`-paginated batches.
  pub async fn recover_resources<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
  ) -> Result<usize> {
    self.recover_resources_until(hub, tenant_id, || false).await
  }

  /// Recovers interrupted resource records until completion or `abort` cancellation (`IF110`).
  pub async fn recover_resources_with_abort<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    abort: &AbortToken,
  ) -> Result<usize> {
    if abort.is_aborted() {
      return Err(Error::Spi(TenantErr::Cancelled));
    }
    let fut = self.recover_resources_until(hub, tenant_id, || abort.is_aborted());
    let mut fut = pin!(fut);
    let mut aborted = pin!(abort.aborted());
    poll_fn(|cx| {
      if abort.is_aborted() || aborted.as_mut().poll(cx).is_ready() {
        return Poll::Ready(Err(Error::Spi(TenantErr::Cancelled)));
      }
      fut.as_mut().poll(cx)
    })
    .await
  }

  /// Recovers interrupted resource records in bounded pages until `should_stop` requests handoff/exit.
  pub async fn recover_resources_until<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    tenant_id: TenantId,
    mut should_stop: impl FnMut() -> bool,
  ) -> Result<usize> {
    let mut start = Vec::new();
    let mut recovered = 0usize;
    loop {
      if should_stop() {
        return Err(Error::Spi(TenantErr::Cancelled));
      }
      let (rows, next_start) = self.scan_resource_page(tenant_id, &start).await?;
      if should_stop() {
        return Err(Error::Spi(TenantErr::Cancelled));
      }
      for row in rows {
        if !matches!(row.state, RESOURCE_PROVISIONING | RESOURCE_RETIRING) {
          continue;
        }
        if should_stop() {
          return Err(Error::Spi(TenantErr::Cancelled));
        }
        if self
          .cleanup_incomplete_resource(
            hub,
            tenant_id,
            EngineId::new(row.engine_id),
            row.resource_id,
            row.incarnation,
          )
          .await?
        {
          recovered += 1;
        }
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    Ok(recovered)
  }
}
