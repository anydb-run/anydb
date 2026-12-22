//! Multi-engine resource directory, principals, credentials and grants.

use anydb_sys_table::{IndexEntry, PutReq, WritePolicy};
use anydb_spi_type::{EngineId, ResourceId, TenantId};
use anydb_spi_tenant::{AuthSession, CapMask, CredentialMode, EngineChain, EngineHub, ProvisionReq, RetireReq};

use crate::{
  error::{Error, Result},
  key::{
    credential_index_value, credential_pk, grant_pk, principal_name_value, principal_pk,
    resource_global_key, resource_name_value, resource_pk,
  },
  model::{
    CredentialRecord, GrantRecord, PrincipalRecord, RESOURCE_ACTIVE, RESOURCE_RETIRED,
    ResourceRecord,
  },
  plane::{TenantPlane, now_ms},
};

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

impl<S: anydb_spi_kv::KvStore + Clone> TenantPlane<S> {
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
    let resource_id_raw = self.alloc_global(b"resource_id").await?;
    let resource_id = ResourceId::new(resource_id_raw)
      .ok_or(Error::InvalidRow("allocated resource id overflow"))?;
    let mut inc_cat = b"inc:".to_vec();
    inc_cat.extend_from_slice(&resource_name_value(
      args.namespace,
      args.engine_id.get(),
      args.name,
    ));
    let incarnation = self.alloc_global(&inc_cat).await?;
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
    let res = hub.provision(args.engine_id, &req).await?;
    if res.resource_id.get() != resource_id_raw || res.incarnation != incarnation {
      return Err(Error::InvalidRow("adapter reservation mismatch"));
    }
    let credential_id = self
      .maybe_issue_credential(hub, args, tenant_id, args.caller.principal_id.get())
      .await?;
    let now = now_ms();
    let record = ResourceRecord {
      resource_id: resource_id_raw,
      tenant_id: tenant_id.get(),
      namespace: args.namespace.to_owned(),
      engine_id: args.engine_id.get(),
      name: args.name.to_owned(),
      state: RESOURCE_ACTIVE,
      incarnation,
      config,
      credential_id,
      created_ms: now,
      updated_ms: now,
    };
    let payload = icode::encode(&record);
    let index_li = vec![IndexEntry {
      id: 1,
      key: resource_name_value(args.namespace, args.engine_id.get(), args.name),
    }];
    self
      .resources
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: resource_pk(resource_id_raw),
          payload,
          index_li,
          policy: WritePolicy::CreateOnly,
        },
      )
      .await?;
    let global_key = resource_global_key(resource_id_raw, tenant_id);
    self
      .store
      .write_batch(
        &[anydb_spi_kv::WriteItem {
          key: global_key,
          op: anydb_spi_kv::WriteOp::Put(tenant_id.get().to_be_bytes().to_vec()),
          cond: anydb_spi_kv::WriteCond::IfAbsent,
        }],
        None,
      )
      .await?;
    Ok(record)
  }

  /// Retires one resource generation and immediately releases its name index.
  pub async fn retire_resource<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    caller: &AuthSession,
    resource_id: u64,
    force: bool,
  ) -> Result<ResourceRecord> {
    let tenant_id = caller.tenant_id;
    let Some(mut record) = self.get_resource(tenant_id, resource_id).await? else {
      return Err(Error::NotFound);
    };
    let Some(meta) = self.load_tenant(tenant_id).await? else {
      return Err(Error::NotFound);
    };
    if !meta.managed_by(caller.tenant_id) {
      return Err(Error::PermissionDenied);
    }
    let req = RetireReq {
      tenant_id,
      resource_id: ResourceId::new(resource_id).ok_or(Error::InvalidRow("zero resource id"))?,
      incarnation: record.incarnation,
      force,
    };
    hub.retire(EngineId::new(record.engine_id), &req).await?;
    record.state = RESOURCE_RETIRED;
    record.updated_ms = now_ms();
    let payload = icode::encode(&record);
    self
      .resources
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: resource_pk(resource_id),
          payload,
          index_li: Vec::new(),
          policy: WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(record)
  }

  /// Creates one tenant-local principal.
  pub async fn create_principal(
    &self,
    caller: &AuthSession,
    name: &str,
    cap_mask: CapMask,
  ) -> Result<PrincipalRecord> {
    if name.is_empty() {
      return Err(Error::InvalidRow("empty principal name"));
    }
    let tenant_id = caller.tenant_id;
    let Some(meta) = self.load_tenant(tenant_id).await? else {
      return Err(Error::NotFound);
    };
    if !meta.managed_by(caller.tenant_id) {
      return Err(Error::PermissionDenied);
    }
    let principal_id = self.alloc_global(b"principal_id").await?;
    let now = now_ms();
    let record = PrincipalRecord {
      principal_id,
      tenant_id: tenant_id.get(),
      name: name.to_owned(),
      cap_mask: cap_mask.raw(),
      enabled: true,
      created_ms: now,
      updated_ms: now,
    };
    let payload = icode::encode(&record);
    self
      .principals
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: principal_pk(principal_id),
          payload,
          index_li: vec![IndexEntry {
            id: 1,
            key: principal_name_value(name),
          }],
          policy: WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Binds one protocol credential to a principal.
  pub async fn bind_credential(
    &self,
    caller: &AuthSession,
    principal_id: u64,
    engine_id: EngineId,
    kind: u8,
    secret: &[u8],
  ) -> Result<CredentialRecord> {
    let tenant_id = caller.tenant_id;
    if self.get_principal(tenant_id, principal_id).await?.is_none() {
      return Err(Error::NotFound);
    }
    let credential_id = self.alloc_global(b"credential_id").await?;
    let now = now_ms();
    let record = CredentialRecord {
      credential_id,
      tenant_id: tenant_id.get(),
      principal_id,
      engine_id: engine_id.get(),
      kind,
      secret: secret.to_vec(),
      enabled: true,
      created_ms: now,
    };
    let payload = icode::encode(&record);
    self
      .credentials
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: credential_pk(credential_id),
          payload,
          index_li: vec![IndexEntry {
            id: 1,
            key: credential_index_value(principal_id, engine_id.get()),
          }],
          policy: WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Creates one grant binding a principal to a resource.
  pub async fn create_grant(
    &self,
    caller: &AuthSession,
    resource_id: u64,
    principal_id: u64,
    cap_mask: CapMask,
  ) -> Result<GrantRecord> {
    let tenant_id = caller.tenant_id;
    if self.get_resource(tenant_id, resource_id).await?.is_none()
      || self.get_principal(tenant_id, principal_id).await?.is_none()
    {
      return Err(Error::NotFound);
    }
    let record = GrantRecord {
      tenant_id: tenant_id.get(),
      resource_id,
      principal_id,
      cap_mask: cap_mask.raw(),
      created_ms: now_ms(),
    };
    let payload = icode::encode(&record);
    self
      .grants
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: grant_pk(resource_id, principal_id),
          payload,
          index_li: Vec::new(),
          policy: WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(record)
  }

  /// Returns one grant row.
  pub async fn get_grant(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    principal_id: u64,
  ) -> Result<Option<GrantRecord>> {
    let Some(raw) = self
      .grants
      .get(&self.store, tenant_id, &grant_pk(resource_id, principal_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("grant decode"))?,
    ))
  }

  /// Lists all credentials bound to one principal and engine.
  pub async fn credentials_of(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    engine_id: EngineId,
  ) -> Result<Vec<CredentialRecord>> {
    let mut req =
      anydb_spi_tenant::SysScanReq::new(anydb_spi_tenant::SysTableId::CREDENTIAL, tenant_id);
    req.limit = 1024;
    let mut cursor = self.credentials.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("credential value decode"))?;
      let record: CredentialRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("credential decode"))?;
      if record.principal_id == principal_id && record.engine_id == engine_id.get() {
        out.push(record);
      }
    }
    Ok(out)
  }

  async fn maybe_issue_credential<H: EngineChain>(
    &self,
    hub: &EngineHub<H>,
    args: &ResourceArgs<'_>,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> Result<Option<u64>> {
    let mode = hub.credential_mode(args.engine_id)?;
    match (mode, args.password) {
      (CredentialMode::None, _) | (CredentialMode::Optional, None) => Ok(None),
      (CredentialMode::Required, None) => {
        Err(Error::Spi(anydb_spi_tenant::Error::InvalidCredential))
      }
      (_, Some(password)) => {
        let payload = hub.encode_credential(args.engine_id, 1, password)?;
        let credential_id = self.alloc_global(b"credential_id").await?;
        let record = CredentialRecord {
          credential_id,
          tenant_id: tenant_id.get(),
          principal_id,
          engine_id: args.engine_id.get(),
          kind: payload.kind,
          secret: payload.bytes,
          enabled: true,
          created_ms: now_ms(),
        };
        let encoded = icode::encode(&record);
        self
          .credentials
          .put(
            &self.store,
            PutReq {
              tenant_id,
              primary_key: credential_pk(credential_id),
              payload: encoded,
              index_li: vec![IndexEntry {
                id: 1,
                key: credential_index_value(principal_id, args.engine_id.get()),
              }],
              policy: WritePolicy::CreateOnly,
            },
          )
          .await?;
        Ok(Some(credential_id))
      }
    }
  }
}
