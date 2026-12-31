//! Resource-scoped Valkey management over the shared tenant directory.
use core::{cell::Cell, fmt};

use anydb_base::crypto::sha256;
use anydb_rel_sys::{ValkeyAclRow, ValkeyAclRowKey, ValkeyReplicaRow, ValkeyReplicaRowKey};
use anydb_spi_kv::{KvErr, KvStore};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{
  ApiTokenPrincipal, AuthSession, CapMask, EngineHub, TenantErr, TriggerCtx, VALKEY_ALL,
  ValkeyAdapter, ValkeyBinding, ValkeyOp,
};
use anydb_spi_type::{EngineId, EngineMask, PrincipalId, ResourceId, TenantId};

use crate::{
  CredentialRecord, PrincipalRecord, RESOURCE_ACTIVE, RESOURCE_PROVISIONING, ResourceArgs,
  ResourceRecord, TenantPlane,
  error::{Error, Result},
  token::caller_effective_cap,
};

const NAMESPACE: &str = "valkey";
const NAME: &str = "default";
const MASK_RETRY_LIMIT: usize = 4;
const PROVISION_WAIT_LIMIT: usize = 64;

/// Resolved upstream replication credential material.
///
/// Debug output never renders the password or verifier bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct ValkeyReplicaAuth {
  /// Credential row identifier this material was resolved from.
  pub credential_id: u64,
  /// Optional ACL user name sent in the upstream `AUTH` command.
  pub user: Option<String>,
  /// Cleartext password sent only in the upstream `AUTH` handshake.
  pub password: String,
  /// SHA-256 fingerprint of the stored verifier for rotation detection.
  pub fingerprint: [u8; 32],
}

impl fmt::Debug for ValkeyReplicaAuth {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ValkeyReplicaAuth")
      .field("credential_id", &self.credential_id)
      .field("user", &self.user)
      .field("password", &"[redacted]")
      .field("fingerprint_len", &self.fingerprint.len())
      .finish()
  }
}

impl ValkeyReplicaAuth {
  /// Returns the verifier fingerprint used to detect credential rotation.
  #[must_use]
  pub const fn fingerprint(&self) -> [u8; 32] {
    self.fingerprint
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Read the active assignment on the replication worker, never per command.
  pub async fn valkey_source(&self, tenant: TenantId) -> Result<Option<(ResourceId, String, u16)>> {
    let Some(resource) = self.valkey_resource(tenant).await? else {
      return Ok(None);
    };
    if self
      .load_gate(tenant)
      .await?
      .blocks_engine(EngineId::VALKEY)
    {
      return Ok(None);
    }
    let txn = self.begin_rel(tenant, ValkeyReplicaRow::TABLE).await?;
    let row = ValkeyReplicaRow::get(
      &txn,
      &ValkeyReplicaRowKey {
        tenant_id: tenant.get(),
        resource_id: resource.get(),
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(row.map(|r| (resource, r.host, r.port)))
  }

  /// Reads the active replica assignment together with its resolved upstream credential.
  ///
  /// A configured credential reference that no longer resolves fails closed instead of
  /// falling back to an unauthenticated handshake.
  pub async fn valkey_source_auth(
    &self,
    tenant: TenantId,
  ) -> Result<Option<(ResourceId, String, u16, Option<ValkeyReplicaAuth>)>> {
    let Some(resource) = self.valkey_resource(tenant).await? else {
      return Ok(None);
    };
    if self
      .load_gate(tenant)
      .await?
      .blocks_engine(EngineId::VALKEY)
    {
      return Ok(None);
    }
    let txn = self.begin_rel(tenant, ValkeyReplicaRow::TABLE).await?;
    let row = ValkeyReplicaRow::get(
      &txn,
      &ValkeyReplicaRowKey {
        tenant_id: tenant.get(),
        resource_id: resource.get(),
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    let auth = match row.credential_id {
      Some(credential_id) => Some(
        self
          .valkey_replica_auth(tenant, credential_id)
          .await?
          .ok_or(Error::PermissionDenied)?,
      ),
      None => None,
    };
    Ok(Some((resource, row.host, row.port, auth)))
  }

  /// Resolves one tenant credential into upstream replication authentication material.
  ///
  /// The password is returned only to the replication handshake and is never stored in
  /// `ValkeyBinding`, static tables, logs, or error messages.
  pub async fn valkey_replica_auth(
    &self,
    tenant: TenantId,
    credential_id: u64,
  ) -> Result<Option<ValkeyReplicaAuth>> {
    let Some((credential, principal)) = self
      .active_replica_credential(tenant, credential_id)
      .await?
    else {
      return Ok(None);
    };
    let fingerprint = sha256(&credential.secret);
    let Ok(password) = String::from_utf8(credential.secret) else {
      return Err(Error::InvalidRow("invalid Valkey replica credential"));
    };
    if password.is_empty() {
      return Err(Error::InvalidRow("invalid Valkey replica credential"));
    }
    Ok(Some(ValkeyReplicaAuth {
      credential_id,
      user: Some(principal.name),
      password,
      fingerprint,
    }))
  }

  fn is_valkey_resource(resource: &ResourceRecord) -> bool {
    resource.engine_id == EngineId::VALKEY.get()
      && resource.namespace == NAMESPACE
      && resource.name == NAME
  }

  async fn valkey_resource(&self, tenant: TenantId) -> Result<Option<ResourceId>> {
    Ok(
      self
        .resource_by_name(tenant, NAMESPACE, EngineId::VALKEY.get(), NAME)
        .await?
        .and_then(|r| ResourceId::new(r.resource_id)),
    )
  }

  async fn active_replica_credential(
    &self,
    tenant: TenantId,
    credential_id: u64,
  ) -> Result<Option<(CredentialRecord, PrincipalRecord)>> {
    let Some(credential) = self.credential_by_id(tenant, credential_id).await? else {
      return Ok(None);
    };
    if credential.engine_id != EngineId::VALKEY.get() {
      return Ok(None);
    }
    let Some(principal) = self.get_principal(tenant, credential.principal_id).await? else {
      return Ok(None);
    };
    if !principal.enabled {
      return Ok(None);
    }
    Ok(Some((credential, principal)))
  }

  /// Sets or clears the tenant switch, returning `(changed, committed_epoch)`.
  async fn set_valkey_mask(
    &self,
    tenant: TenantId,
    enabled: bool,
    expected_epoch: Option<u64>,
  ) -> Result<(bool, u64)> {
    for attempt in 0..MASK_RETRY_LIMIT {
      let Some(current) = self.load_tenant(tenant).await? else {
        return Err(Error::NotFound);
      };
      if expected_epoch.is_some_and(|epoch| current.epoch != epoch) {
        return Ok((false, current.epoch));
      }
      if EngineMask::from_raw(current.engine_mask).contains(EngineId::VALKEY) == enabled {
        return Ok((false, current.epoch));
      }
      let changed = Cell::new(false);
      let result = self
        .mutate_tenant(tenant, tenant, |meta| {
          if expected_epoch.is_some_and(|epoch| meta.epoch != epoch) {
            return;
          }
          let mut mask = EngineMask::from_raw(meta.engine_mask);
          if enabled {
            if !mask.contains(EngineId::VALKEY) {
              let _ = mask.insert(EngineId::VALKEY);
              changed.set(true);
            }
          } else if mask.contains(EngineId::VALKEY) {
            let _ = mask.remove(EngineId::VALKEY);
            changed.set(true);
          }
          if changed.get() {
            meta.engine_mask = mask.raw();
          }
        })
        .await;
      match result {
        Ok(meta) => return Ok((changed.get(), meta.epoch)),
        Err(Error::Conflict) | Err(Error::Kv(KvErr::Conflict))
          if attempt + 1 < MASK_RETRY_LIMIT =>
        {
          hio_exec::yield_now().await;
        }
        Err(err) => return Err(err),
      }
    }
    Err(Error::Conflict)
  }

  /// Re-enables the tenant switch and verifies the committed mask contains Valkey.
  async fn ensure_valkey_mask(&self, tenant: TenantId) -> Result<()> {
    self.set_valkey_mask(tenant, true, None).await?;
    let current = self.load_tenant(tenant).await?.ok_or(Error::NotFound)?;
    if !EngineMask::from_raw(current.engine_mask).contains(EngineId::VALKEY) {
      return Err(Error::Conflict);
    }
    Ok(())
  }

  /// Reports whether the live tenant Valkey resource is still present.
  async fn has_live_valkey_resource(&self, tenant: TenantId) -> Result<bool> {
    let resources = self.pending_retire_resources_of(tenant).await?;
    Ok(resources.iter().any(Self::is_valkey_resource))
  }

  /// Finds the tenant Valkey resource in any non-retired lifecycle state.
  async fn find_valkey_record(&self, tenant: TenantId) -> Result<Option<ResourceRecord>> {
    let resources = self.pending_retire_resources_of(tenant).await?;
    Ok(resources.into_iter().find(Self::is_valkey_resource))
  }

  /// Waits for a concurrent Valkey reservation to publish and returns its resource id.
  async fn await_valkey_resource(&self, tenant: TenantId) -> Result<Option<ResourceId>> {
    for attempt in 0..PROVISION_WAIT_LIMIT {
      if let Some(record) = self.find_valkey_record(tenant).await? {
        if record.state == RESOURCE_ACTIVE {
          return ResourceId::new(record.resource_id)
            .map(Some)
            .ok_or(Error::InvalidRow("invalid resource id"));
        }
        if record.state != RESOURCE_PROVISIONING {
          return Ok(None);
        }
      } else if let Some(id) = self.valkey_resource(tenant).await? {
        return Ok(Some(id));
      } else {
        return Ok(None);
      }
      if attempt + 1 < PROVISION_WAIT_LIMIT {
        hio_exec::yield_now().await;
      }
    }
    self.valkey_resource(tenant).await
  }

  /// Clears the switch only while a fresh snapshot shows no live Valkey resource.
  async fn rollback_valkey_mask(&self, tenant: TenantId, set_epoch: u64) -> Result<()> {
    if self.has_live_valkey_resource(tenant).await? {
      return Ok(());
    }
    self.set_valkey_mask(tenant, false, Some(set_epoch)).await?;
    for _ in 0..MASK_RETRY_LIMIT {
      let Some(current) = self.load_tenant(tenant).await? else {
        return Err(Error::NotFound);
      };
      if self.has_live_valkey_resource(tenant).await? {
        return self.ensure_valkey_mask(tenant).await;
      }
      if !EngineMask::from_raw(current.engine_mask).contains(EngineId::VALKEY) {
        return Ok(());
      }
      // Another failed caller may have advanced the epoch before this rollback ran.
      // Clear the stale bit against the latest snapshot only while no resource is live.
      let (changed, _) = self
        .set_valkey_mask(tenant, false, Some(current.epoch))
        .await?;
      if changed && self.has_live_valkey_resource(tenant).await? {
        self.ensure_valkey_mask(tenant).await?;
      }
      if changed {
        return Ok(());
      }
      hio_exec::yield_now().await;
    }
    if !self.has_live_valkey_resource(tenant).await? {
      self.set_valkey_mask(tenant, false, None).await?;
    }
    if self.has_live_valkey_resource(tenant).await? {
      self.ensure_valkey_mask(tenant).await?;
    }
    Ok(())
  }

  /// Enables the tenant switch and provisions the single Valkey resource, compensating on failure.
  async fn enable_valkey(
    &self,
    tenant: TenantId,
    caller: PrincipalId,
    cap: CapMask,
  ) -> Result<ResourceId> {
    let (toggled, set_epoch) = self.set_valkey_mask(tenant, true, None).await?;
    if let Some(id) = self.valkey_resource(tenant).await? {
      return Ok(id);
    }
    let session = AuthSession {
      tenant_id: tenant,
      principal_id: caller,
      engine_id: EngineId::PG,
      cap_mask: cap,
      trigger_ctx: TriggerCtx::new(0),
      is_system: false,
    };
    let hub = EngineHub::empty().with(ValkeyAdapter);
    let args = ResourceArgs {
      caller: &session,
      namespace: NAMESPACE,
      engine_id: EngineId::VALKEY,
      name: NAME,
      config: &[],
      password: None,
    };
    match self.provision_resource(&hub, &args).await {
      Ok(record) => {
        let id =
          ResourceId::new(record.resource_id).ok_or(Error::InvalidRow("invalid resource id"))?;
        // Re-assert and verify the switch before reporting the published resource.
        self.ensure_valkey_mask(tenant).await?;
        Ok(id)
      }
      Err(err) => {
        // A concurrent caller may still own the provisioning reservation for this name.
        if let Some(id) = self.await_valkey_resource(tenant).await? {
          self.ensure_valkey_mask(tenant).await?;
          return Ok(id);
        }
        if toggled && let Err(rollback_err) = self.rollback_valkey_mask(tenant, set_epoch).await {
          // Keep the original provisioning failure while surfacing the rollback failure.
          return Err(Error::Spi(TenantErr::Backend(
            format!("{err}; valkey mask rollback failed: {rollback_err}").into(),
          )));
        }
        Err(err)
      }
    }
  }

  pub(crate) async fn manage_valkey(
    &self,
    tenant: TenantId,
    caller: PrincipalId,
    op: ValkeyOp,
  ) -> Result<ResourceId> {
    let cap = caller_effective_cap(self, tenant, caller, None).await?;
    if !cap.contains(CapMask::TENANT_ADMIN) {
      return Err(Error::PermissionDenied);
    }
    if op == ValkeyOp::Enable {
      return self.enable_valkey(tenant, caller, cap).await;
    }
    let resource = self.valkey_resource(tenant).await?.ok_or(Error::NotFound)?;
    let tenant_id = tenant.get();
    let resource_id = resource.get();
    if let ValkeyOp::AclSet {
      principal,
      db,
      ref prefix,
      mask,
    } = op
    {
      if db >= 16 || prefix.len() > 1024 || mask == 0 || mask & !VALKEY_ALL != 0 {
        return Err(Error::InvalidRow("invalid Valkey ACL"));
      }
      if !self
        .get_principal(tenant, principal.get())
        .await?
        .is_some_and(|p| p.enabled)
      {
        return Err(Error::NotFound);
      }
    }
    let replica_credential_id = match &op {
      ValkeyOp::ReplicaSet {
        host,
        port,
        credential_id,
      } => {
        if *port == 0
          || host.is_empty()
          || host.len() > 253
          || !host
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b".-:".contains(&c))
        {
          return Err(Error::InvalidRow("invalid Valkey upstream"));
        }
        if let Some(credential_id) = *credential_id
          && self
            .active_replica_credential(tenant, credential_id.get())
            .await?
            .is_none()
        {
          return Err(Error::PermissionDenied);
        }
        (*credential_id).map(|credential_id| credential_id.get())
      }
      _ => None,
    };
    let mut txn = self.begin_rel(tenant, ValkeyAclRow::TABLE).await?;
    match op {
      ValkeyOp::AclSet {
        principal,
        db,
        prefix,
        mask,
      } => {
        ValkeyAclRow::put(
          &mut txn,
          &ValkeyAclRow {
            tenant_id,
            resource_id,
            principal_id: principal.get(),
            db_id: db,
            key_prefix: prefix,
            cap_mask: mask,
          },
        )
        .await?
      }
      ValkeyOp::AclRm(id) => {
        ValkeyAclRow::remove(
          &mut txn,
          &ValkeyAclRowKey {
            tenant_id,
            resource_id,
            principal_id: id.get(),
          },
        )
        .await?;
      }
      ValkeyOp::ReplicaSet { host, port, .. } => {
        ValkeyReplicaRow::put(
          &mut txn,
          &ValkeyReplicaRow {
            tenant_id,
            resource_id,
            host,
            port,
            credential_id: replica_credential_id,
          },
        )
        .await?
      }
      ValkeyOp::ReplicaRm => {
        ValkeyReplicaRow::remove(
          &mut txn,
          &ValkeyReplicaRowKey {
            tenant_id,
            resource_id,
          },
        )
        .await?;
      }
      ValkeyOp::Enable => return Err(Error::Conflict),
    }
    txn.commit().await?;
    Ok(resource)
  }

  pub(crate) async fn resolve_valkey(&self, session: &ApiTokenPrincipal) -> Result<ValkeyBinding> {
    let tenant = session.tenant_id;
    let resource = self.valkey_resource(tenant).await?.ok_or(Error::NotFound)?;
    if session.resource_id.is_some_and(|r| r != resource)
      || !session.engine_mask.contains(EngineId::VALKEY)
    {
      return Err(Error::PermissionDenied);
    }
    let tenant_id = tenant.get();
    let resource_id = resource.get();
    let txn = self.begin_rel(tenant, ValkeyAclRow::TABLE).await?;
    let acl = ValkeyAclRow::get(
      &txn,
      &ValkeyAclRowKey {
        tenant_id,
        resource_id,
        principal_id: session.principal_id.get(),
      },
    )
    .await?;
    let replica = ValkeyReplicaRow::get(
      &txn,
      &ValkeyReplicaRowKey {
        tenant_id,
        resource_id,
      },
    )
    .await?;
    txn.rollback().await?;
    let acl = acl.ok_or(Error::PermissionDenied)?;
    let mask = acl.cap_mask & session.effective_cap.raw() & VALKEY_ALL;
    if mask == 0 {
      return Err(Error::PermissionDenied);
    }
    Ok(ValkeyBinding {
      resource,
      db: acl.db_id,
      prefix: acl.key_prefix,
      mask,
      upstream: replica.map(|r| (r.host, r.port)),
    })
  }
}
