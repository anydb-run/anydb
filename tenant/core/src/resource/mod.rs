//! Multi-engine resource directory, principals, credentials, and grants over R03 tables.

mod principal;
mod recovery;

use core::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};

use anydb_base::hio_ctrl::cas_backoff_wait;
use anydb_rel_sys::{
  GlobalNameRow, GlobalNameRowKey, GlobalRouteRow, GlobalRouteRowKey, PrincipalRow,
  PrincipalRowKey, ResourceRow, ResourceRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KvErr, KvStore, WriteCond};
use anydb_spi_rel::{
  PutMode, RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBuilder, RowBytes,
  RowKeyAad, RowRange, ShardKey, static_row_aad_key,
};
use anydb_spi_tenant::{
  AuthSession, CredentialMode, CredentialPayload, EngineChain, EngineHub, ProvisionReq, RetireReq,
  TenantErr,
};
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceId, ResourceId, RowScratch, TenantId};
use anydb_store::KvRelTxn;
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  key::{
    AllocCategory, GLOBAL_NAME_KIND_INC, ROUTE_KIND_RESOURCE_OWNER, decode_quota_cnt,
    decode_row_buf, insert_only, resource_quota_key,
  },
  model::{
    CAP_TENANT_ADMIN, CredentialRecord, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, RESOURCE_RETIRED,
    RESOURCE_RETIRING, ResourceRecord, tenant_meta_from_row,
  },
  plane::{TenantPlane, resource_owner_route_key},
};

/// Polls `fut` until it completes or `abort` cancels it, returning `None` when cancelled.
pub(crate) async fn race_abort<F: Future>(abort: &AbortToken, fut: F) -> Option<F::Output> {
  let mut fut = pin!(fut);
  let mut aborted = pin!(abort.aborted());
  poll_fn(|cx| {
    if abort.is_aborted() || aborted.as_mut().poll(cx).is_ready() {
      return Poll::Ready(None);
    }
    fut.as_mut().poll(cx).map(Some)
  })
  .await
}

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

#[derive(Clone, Copy)]
pub(crate) struct IncompleteResourceRef {
  pub(crate) tenant_id: TenantId,
  pub(crate) engine_id: EngineId,
  pub(crate) resource_id: u64,
  pub(crate) incarnation: u64,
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
    self
      .resource_credential_id_with_deadline(tenant_id, resource_id, None)
      .await
  }

  pub(crate) async fn resource_credential_id_with_deadline(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<u64>> {
    let txn = self
      .begin_rel_with_deadline(TenantId::ROOT, GlobalNameRow::TABLE, deadline)
      .await?;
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

  /// Checks the tenant gate and charges one new resource in the caller's reservation transaction.
  /// Replaying an existing reservation must never charge another unit.
  pub async fn reserve_resource_quota(
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    engine_id: EngineId,
  ) -> Result<()> {
    let row = TenantRow::get(
      txn,
      &TenantRowKey {
        tenant_id: tenant_id.get(),
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    let meta = tenant_meta_from_row(row);
    if meta.gate().blocks_engine(engine_id) {
      return Err(Error::GateBlocked);
    }
    let key = resource_quota_key(tenant_id);
    let raw = txn.get_raw(&key).await?;
    let used = decode_quota_cnt(raw.as_deref())?;
    if meta.resource_limit > 0 && used >= u64::from(meta.resource_limit) {
      return Err(Error::Spi(TenantErr::QuotaExceeded));
    }
    let next = used
      .checked_add(1)
      .ok_or(Error::Conflict)?
      .to_be_bytes()
      .to_vec();
    let cond = if raw.is_some() {
      WriteCond::IfPresent
    } else {
      WriteCond::IfAbsent
    };
    txn.put_raw_cond(key, next, cond)?;
    Ok(())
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
    if args.namespace.trim().is_empty() {
      return Err(Error::InvalidRow("resource namespace cannot be empty"));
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

    let resource_id_raw = self.next_global_id(AllocCategory::Resource).await?;
    let resource_id = ResourceId::new(resource_id_raw)
      .ok_or(Error::InvalidRow("allocated resource id overflow"))?;
    let cred_id = if encoded_cred.is_some() {
      Some(self.next_global_id(AllocCategory::Credential).await?)
    } else {
      None
    };

    let inc_name = format!("{}:{}:{}", tenant_id.get(), args.namespace, args.name);
    let mut incarnation = 1u64;
    let mut cred_owner_key: Option<String> = None;
    let mut reserved = false;

    for attempt in 0..QUOTA_RETRY_LIMIT {
      let mut txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
      if let Err(err) = Self::reserve_resource_quota(&mut txn, tenant_id, args.engine_id).await {
        txn.rollback().await?;
        return Err(err);
      }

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

      let ts = self.current_ms();
      let pending = ResourceRow {
        resource_id: resource_id_raw,
        tenant_id: tenant_id.get(),
        namespace: args.namespace.to_owned(),
        engine_id: args.engine_id.get(),
        name: args.name.to_owned(),
        incarnation,
        state: RESOURCE_PROVISIONING,
        tier: 0,
        config: config.clone(),
        home_region: 0,
        jurisdiction_tag: 0,
        jurisdiction_custom: 0,
        default_kek_id: 0,
        created_ms: ts,
        retired_ms: None,
      };
      insert_only(&mut txn, &pending).await?;
      match txn.commit().await {
        Ok(_) => {
          reserved = true;
          break;
        }
        Err(RelErr::Kv(ref kv))
          if matches!(**kv, KvErr::Conflict) && attempt + 1 < QUOTA_RETRY_LIMIT =>
        {
          let _ = cas_backoff_wait(u32::try_from(attempt).unwrap_or(u32::MAX), None).await;
          continue;
        }
        Err(err) => return Err(Error::from(err)),
      }
    }
    if !reserved {
      return Err(Error::Conflict);
    }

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
    let incomplete = IncompleteResourceRef {
      tenant_id,
      engine_id: args.engine_id,
      resource_id: resource_id_raw,
      incarnation,
    };
    if let Err(err) = hub.provision(args.engine_id, &req).await {
      let _ = self
        .cleanup_incomplete_resource(hub, incomplete, None)
        .await?;
      return Err(Error::Spi(err));
    }

    let cred = cred_id
      .zip(encoded_cred.as_ref().zip(cred_owner_key))
      .map(|(cid, (payload, owner_key))| (cid, payload, owner_key));
    match self
      .publish_provisioned_resource(
        tenant_id,
        args.caller.principal_id.get(),
        resource_id_raw,
        incarnation,
        cred,
      )
      .await
    {
      Ok(published) => Ok(published),
      Err(err) => {
        let Some(current) = self
          .read_raw_resource_row(tenant_id, resource_id_raw)
          .await?
        else {
          return Err(err);
        };
        if current.incarnation == incarnation && current.state == RESOURCE_ACTIVE {
          let resolved_cred_id = if cred_id.is_some() {
            self
              .resource_credential_id(tenant_id, resource_id_raw)
              .await?
          } else {
            None
          };
          return Ok(ResourceRecord::from_row(current, resolved_cred_id));
        }
        if current.incarnation != incarnation || current.state == RESOURCE_RETIRED {
          return Err(err);
        }
        let _ = self
          .cleanup_incomplete_resource(hub, incomplete, None)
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
    let key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id,
    };
    let row = ResourceRow::get(&txn, &key).await?;
    txn.rollback().await?;
    Ok(row)
  }

  async fn put_resource_update(&self, txn: &mut KvRelTxn<S>, row: &ResourceRow) -> Result<()> {
    let key = row.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let mut encoded = Vec::new();
    let aad_key = static_row_aad_key(ResourceRow::TABLE, shard.as_slice(), handle.as_slice())?;
    let aad = RowKeyAad::new(KeyspaceId::default(), &aad_key);
    let mut builder = RowBuilder::new_with_aad(&mut encoded, aad);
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
    resource_id: u64,
    incarnation: u64,
    cred: Option<(u64, &CredentialPayload, String)>,
  ) -> Result<ResourceRecord> {
    let mut txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let key = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id,
    };
    let Some(mut current) = ResourceRow::get(&txn, &key).await? else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    if current.state != RESOURCE_PROVISIONING || current.incarnation != incarnation {
      txn.rollback().await?;
      return Err(Error::Conflict);
    }

    // Active rows persist `created_ms` and `retired_ms: None` without a separate `updated_ms`,
    // so construct the returned snapshot from the persisted row via `ResourceRecord::from_row`.
    current.state = RESOURCE_ACTIVE;
    current.retired_ms = None;
    self.put_resource_update(&mut txn, &current).await?;

    insert_only(
      &mut txn,
      &GlobalRouteRow {
        route_key: resource_owner_route_key(resource_id),
        tenant_id: tenant_id.get(),
        engine_id: current.engine_id,
        resource_id,
        kind: ROUTE_KIND_RESOURCE_OWNER,
      },
    )
    .await?;

    let mut attached_cred_id = None;
    if let Some((cid, payload, owner_key)) = cred {
      let cred_rec = CredentialRecord {
        credential_id: cid,
        tenant_id: tenant_id.get(),
        principal_id,
        engine_id: current.engine_id,
        kind: payload.kind,
        secret: payload.bytes.clone(),
        enabled: true,
        created_ms: self.current_ms(),
        expires_ms: None,
      };
      insert_only(&mut txn, &cred_rec.to_row(owner_key)).await?;
      GlobalNameRow::put(
        &mut txn,
        &GlobalNameRow {
          kind: GLOBAL_NAME_KIND_RES_CRED,
          engine_id: 0,
          name: format!("{}:{}", tenant_id.get(), resource_id),
          tenant_id: tenant_id.get(),
          subject_id: cid,
        },
      )
      .await?;
      attached_cred_id = Some(cid);
    }
    txn.commit().await?;
    Ok(ResourceRecord::from_row(current, attached_cred_id))
  }

  async fn decrement_resource_quota(
    &self,
    txn: &mut KvRelTxn<S>,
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
    target: IncompleteResourceRef,
    abort: Option<&AbortToken>,
  ) -> Result<bool> {
    let IncompleteResourceRef {
      tenant_id,
      engine_id,
      resource_id: resource_id_raw,
      incarnation,
    } = target;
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
      let cleanup_key = H::retirement_key(engine_id, res_id).map_err(Error::Spi)?;
      row.state = RESOURCE_RETIRING;
      row.name = retiring_name(&row.name, row.resource_id);
      row.retired_ms = None;
      self.put_resource_update(&mut claim_txn, &row).await?;
      if let Some(key) = cleanup_key {
        claim_txn.put_raw_cond(key, Vec::new(), WriteCond::None)?;
      }
      match claim_txn.commit().await {
        Ok(_) => {}
        Err(RelErr::Kv(ref kv)) if matches!(**kv, KvErr::Conflict | KvErr::AlreadyExists) => {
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

    let req = RetireReq {
      tenant_id,
      resource_id: res_id,
      incarnation,
      force: true,
    };
    let retire_fut = hub.retire(engine_id, &req);
    // Once the external retire is invoked, cancellation stops waiting on it but
    // never interrupts the catalog/quota finalize of a completed retire.
    let retire_res = match abort {
      Some(token) => race_abort(token, retire_fut)
        .await
        .unwrap_or(Err(TenantErr::Cancelled)),
      None => retire_fut.await,
    };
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
        curr.retired_ms = Some(self.current_ms());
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

    let res_id = ResourceId::new(resource_id).ok_or(Error::InvalidRow("zero resource id"))?;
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
        let cleanup_key =
          H::retirement_key(EngineId::new(current.engine_id), res_id).map_err(Error::Spi)?;
        current.state = RESOURCE_RETIRING;
        current.name = retiring_name(&current.name, current.resource_id);
        current.retired_ms = None;
        self.put_resource_update(&mut txn, &current).await?;
        if let Some(key) = cleanup_key {
          txn.put_raw_cond(key, Vec::new(), WriteCond::None)?;
        }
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
    current.retired_ms = Some(self.current_ms());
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
    self
      .scan_resource_page_with_deadline(tenant_id, start, None)
      .await
  }

  pub(crate) async fn scan_resource_page_with_deadline(
    &self,
    tenant_id: TenantId,
    start: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<ResourceRow>, Option<Vec<u8>>)> {
    let limit = RESOURCE_RECOVERY_PAGE_LIMIT;
    let shard = ShardKey::from_u64(tenant_id.get());
    let txn = self
      .begin_rel_with_deadline(tenant_id, ResourceRow::TABLE, deadline)
      .await?;
    let range = RowRange::forward(shard, start.to_vec(), Vec::new(), limit);
    let mut scan = txn.scan(ResourceRow::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut rows = Vec::new();
    let mut last_resource_id = 0u64;
    while rows.len() < limit && scan.next_batch(&mut batch, limit - rows.len()).await? > 0 {
      for raw in batch.iter() {
        let row: ResourceRow = decode_row_buf(raw, &mut scratch)?;
        last_resource_id = row.resource_id;
        rows.push(row);
      }
    }
    txn.rollback().await?;
    let next_start = if rows.len() < limit {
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
}
