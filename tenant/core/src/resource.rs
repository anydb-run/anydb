//! Multi-engine resource directory, principals, credentials, and grants over R03 tables.

use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GlobalNameRow, GlobalNameRowKey, GlobalRouteRow, GrantRow,
  GrantRowKey, PrincipalPgRow, PrincipalRow, ResourceRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  IndexRange, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey,
};
use anydb_spi_tenant::{
  AuthSession, CapMask, CredentialMode, EngineChain, EngineHub, ProvisionReq, RetireReq,
};
use anydb_spi_type::{Datum, EngineId, IndexId, ResourceId, TenantId};
use anydb_store::encode_spi_key_col;

use crate::{
  error::{Error, Result},
  key::{
    ALLOC_CREDENTIAL, ALLOC_PRINCIPAL, ALLOC_RESOURCE, GLOBAL_NAME_KIND_INC,
    ROUTE_KIND_RESOURCE_OWNER, insert_only,
  },
  model::{
    CAP_TENANT_ADMIN, CredentialRecord, GrantRecord, PrincipalRecord, RESOURCE_ACTIVE,
    RESOURCE_RETIRED, ResourceRecord,
  },
  plane::{TenantPlane, now_ms, resource_owner_route_key},
};

const GLOBAL_NAME_KIND_RES_CRED: u8 = 2;
const IDX_CRED_PRINCIPAL_ENGINE: IndexId = IndexId::new(1);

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

  /// Provisions one logical resource through the static engine hub.
  pub async fn provision_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    args: &ResourceArgs<'_>,
  ) -> Result<ResourceRecord> {
    let tenant_id = args.caller.tenant_id;
    if self.cached_gate(tenant_id).blocks_engine(args.engine_id) {
      return Err(Error::GateBlocked);
    }
    if !hub.is_registered(args.engine_id) {
      return Err(Error::Spi(anydb_spi_tenant::Error::EngineNotRegistered));
    }
    if let Some(meta) = self.load_tenant(tenant_id).await?
      && meta.resource_limit > 0
    {
      let live = self
        .resources_of(tenant_id)
        .await?
        .iter()
        .filter(|record| record.state != RESOURCE_RETIRED)
        .count();
      if live >= meta.resource_limit as usize {
        return Err(Error::Spi(anydb_spi_tenant::Error::QuotaExceeded));
      }
    }
    hub.validate_resource_name(args.engine_id, args.name)?;
    let config = hub.parse_config(args.engine_id, args.config)?;
    let resource_id_raw = self.alloc_global_u8(ALLOC_RESOURCE).await?;
    let resource_id = ResourceId::new(resource_id_raw)
      .ok_or(Error::InvalidRow("allocated resource id overflow"))?;

    // Bump per-(tenant, namespace, engine, name) incarnation via GlobalNameRow (252).
    let inc_name = format!(
      "{}:{}:{}",
      tenant_id.get(),
      args.namespace,
      args.name
    );
    let mut ntxn = self.begin_rel(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let inc_key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_INC,
      engine_id: args.engine_id.get(),
      name: inc_name.clone(),
    };
    let incarnation = GlobalNameRow::get(&ntxn, &inc_key)
      .await?
      .map_or(1, |row| row.subject_id.saturating_add(1));
    GlobalNameRow::put(
      &mut ntxn,
      &GlobalNameRow {
        kind: GLOBAL_NAME_KIND_INC,
        engine_id: args.engine_id.get(),
        name: inc_name,
        tenant_id: tenant_id.get(),
        subject_id: incarnation,
      },
    )
    .await?;
    ntxn.commit().await?;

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
    let _res = hub.provision(args.engine_id, &req).await?;
    let cred_id = if let Some(password) = args.password {
      let mode = hub.credential_mode(args.engine_id)?;
      if mode == CredentialMode::None {
        return Err(Error::Spi(anydb_spi_tenant::Error::InvalidCredential));
      }
      let payload = hub.encode_credential(args.engine_id, 1, password)?;
      let cred = self
        .bind_credential(
          args.caller,
          args.caller.principal_id.get(),
          args.engine_id,
          payload.kind,
          &payload.bytes,
        )
        .await?;
      Some(cred.credential_id)
    } else if hub.credential_mode(args.engine_id)? == CredentialMode::Required {
      return Err(Error::Spi(anydb_spi_tenant::Error::InvalidCredential));
    } else {
      None
    };

    let ts = now_ms();
    let record = ResourceRecord {
      resource_id: resource_id_raw,
      tenant_id: tenant_id.get(),
      namespace: args.namespace.to_owned(),
      engine_id: args.engine_id.get(),
      name: args.name.to_owned(),
      state: RESOURCE_ACTIVE,
      incarnation,
      config,
      credential_id: cred_id,
      created_ms: ts,
      updated_ms: ts,
    };

    let mut txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    insert_only(&mut txn, &record.to_row()).await?;
    txn.commit().await?;

    let mut rtxn = self.begin_rel(TenantId::ROOT, GlobalRouteRow::TABLE).await?;
    insert_only(
      &mut rtxn,
      &GlobalRouteRow {
        route_key: resource_owner_route_key(resource_id_raw),
        tenant_id: tenant_id.get(),
        engine_id: args.engine_id.get(),
        resource_id: resource_id_raw,
        kind: ROUTE_KIND_RESOURCE_OWNER,
      },
    )
    .await?;
    rtxn.commit().await?;

    if let Some(cid) = cred_id {
      let mut gtxn = self.begin_rel(TenantId::ROOT, GlobalNameRow::TABLE).await?;
      GlobalNameRow::put(
        &mut gtxn,
        &GlobalNameRow {
          kind: GLOBAL_NAME_KIND_RES_CRED,
          engine_id: 0,
          name: format!("{}:{}", tenant_id.get(), resource_id_raw),
          tenant_id: tenant_id.get(),
          subject_id: cid,
        },
      )
      .await?;
      gtxn.commit().await?;
    }

    Ok(record)
  }

  /// Retires one resource and drops its unique name binding when active.
  pub async fn retire_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    caller: &AuthSession,
    resource_id: u64,
    _cascade: bool,
  ) -> Result<ResourceRecord> {
    let mut record = self
      .get_resource(caller.tenant_id, resource_id)
      .await?
      .ok_or(Error::NotFound)?;
    if record.tenant_id != caller.tenant_id.get() {
      return Err(Error::PermissionDenied);
    }
    if record.state == RESOURCE_RETIRED {
      return Ok(record);
    }
    let res_id = ResourceId::new(resource_id).ok_or(Error::InvalidRow("zero resource id"))?;
    hub
      .retire(
        EngineId::new(record.engine_id),
        &RetireReq {
          tenant_id: caller.tenant_id,
          resource_id: res_id,
          incarnation: record.incarnation,
          force: false,
        },
      )
      .await?;
    record.state = RESOURCE_RETIRED;
    record.updated_ms = now_ms();
    let mut row = record.to_row();
    row.name = format!("{}#retired:{}", record.name, record.resource_id);

    let mut txn = self.begin_rel(caller.tenant_id, ResourceRow::TABLE).await?;
    ResourceRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Creates one tenant-local principal identity.
  pub async fn create_principal(
    &self,
    caller: &AuthSession,
    name: &str,
    cap_mask: CapMask,
  ) -> Result<PrincipalRecord> {
    if name.trim().is_empty() {
      return Err(Error::InvalidRow("principal name cannot be empty"));
    }
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let principal_id = self.alloc_global_u8(ALLOC_PRINCIPAL).await?;
    let ts = now_ms();
    let record = PrincipalRecord {
      principal_id,
      tenant_id: caller.tenant_id.get(),
      name: name.to_owned(),
      cap_mask: cap_mask.raw(),
      enabled: true,
      created_ms: ts,
      updated_ms: ts,
    };
    let mut txn = self.begin_rel(caller.tenant_id, PrincipalRow::TABLE).await?;
    insert_only(&mut txn, &record.to_row()).await?;
    insert_only(
      &mut txn,
      &GrantRow {
        tenant_id: caller.tenant_id.get(),
        resource_id: 0,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id: caller.principal_id.get(),
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id,
        tenant_id: caller.tenant_id.get(),
        pg_oid: u32::try_from(principal_id).unwrap_or(u32::MAX),
        can_login: true,
        superuser: cap_mask.raw() == u64::MAX,
        can_create_db: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        can_create_role: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        bypass_rls: cap_mask.raw() == u64::MAX,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Binds one engine-specific credential to an existing principal.
  pub async fn bind_credential(
    &self,
    caller: &AuthSession,
    principal_id: u64,
    engine_id: EngineId,
    kind: u8,
    secret: &[u8],
  ) -> Result<CredentialRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let cred_key = match self.get_principal(caller.tenant_id, principal_id).await? {
      Some(principal) => principal.name,
      None if caller.principal_id.get() == principal_id => format!("p{principal_id}"),
      None => return Err(Error::NotFound),
    };
    let credential_id = self.alloc_global_u8(ALLOC_CREDENTIAL).await?;
    let record = CredentialRecord {
      credential_id,
      tenant_id: caller.tenant_id.get(),
      principal_id,
      engine_id: engine_id.get(),
      kind,
      secret: secret.to_vec(),
      enabled: true,
      created_ms: now_ms(),
    };
    let mut txn = self.begin_rel(caller.tenant_id, CredentialRow::TABLE).await?;
    insert_only(&mut txn, &record.to_row(cred_key)).await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Grants capabilities on one resource to one principal inside the same tenant.
  pub async fn create_grant(
    &self,
    caller: &AuthSession,
    resource_id: u64,
    principal_id: u64,
    cap_mask: CapMask,
  ) -> Result<GrantRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    if self.get_resource(caller.tenant_id, resource_id).await?.is_none() {
      return Err(Error::NotFound);
    }
    if self.get_principal(caller.tenant_id, principal_id).await?.is_none() {
      return Err(Error::NotFound);
    }
    let ts = now_ms();
    let row = GrantRow {
      tenant_id: caller.tenant_id.get(),
      resource_id,
      principal_id,
      cap_mask: cap_mask.raw(),
      grantor_id: caller.principal_id.get(),
      created_ms: ts,
      expires_ms: None,
    };
    let mut txn = self.begin_rel(caller.tenant_id, GrantRow::TABLE).await?;
    GrantRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    Ok(GrantRecord::from_row(row))
  }

  /// Reads one explicit grant row.
  pub async fn get_grant(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    principal_id: u64,
  ) -> Result<Option<GrantRecord>> {
    let txn = self.begin_rel(tenant_id, GrantRow::TABLE).await?;
    let row = GrantRow::get(
      &txn,
      &GrantRowKey {
        tenant_id: tenant_id.get(),
        resource_id,
        principal_id,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.map(GrantRecord::from_row))
  }

  /// Lists credentials owned by `(tenant_id, principal_id, engine_id)` via secondary index.
  pub async fn credentials_of(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    engine_id: EngineId,
  ) -> Result<Vec<CredentialRecord>> {
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(principal_id),
        Datum::Uint2(engine_id.get()),
      ],
      &mut start,
    );
    let end = ordkey::prefix_end(&start).unwrap_or_default();
    let handle_li = RelIndex::range(
      &self.rel,
      &txn,
      CredentialRow::TABLE,
      IDX_CRED_PRINCIPAL_ENGINE,
      &IndexRange {
        shard,
        start,
        end,
        reverse: false,
        limit: 1024,
      },
    )
    .await?;
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      let mut pk = CredentialRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CredentialRow::get(&txn, &pk).await? {
        out.push(CredentialRecord::from_row(row));
      }
    }
    txn.rollback().await?;
    Ok(out)
  }
}
