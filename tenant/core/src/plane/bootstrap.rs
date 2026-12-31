//! Atomic 5-item root tenant bootstrap and emergency root credential reset.

use core::fmt::Write as _;

use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GlobalAllocRow, GlobalAllocRowKey, GlobalRouteRow, GrantRow,
  PrincipalPgRow, PrincipalRow, PrincipalRowKey, TenantRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn};
use anydb_spi_type::{EngineId, EngineMask, RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::{
    ALLOC_BOOTSTRAP_COMPLETED, AllocCategory, ROUTE_KIND_TENANT_SLUG, decode_row_bytes, insert_only,
  },
  model::{AccessKeyId, TenantMeta, tenant_meta_from_row, tenant_meta_into_row},
  plane::{RuleCacheEntry, TenantPlane, now_ms, slug_route_key},
};

/// One root credential issued by the multi-engine bootstrap transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapCredential {
  /// Allocated credential identifier.
  pub credential_id: u64,
  /// Engine the credential authenticates against.
  pub engine_id: EngineId,
  /// Protocol credential kind tag.
  pub kind: u8,
  /// Public lookup key (admin name or `AK...` S3 access key id).
  pub access_key: String,
  /// Secret verifier material.
  pub secret: Vec<u8>,
}

/// Root bootstrap outcome: tenant metadata plus every issued root credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BootstrapRootOutcome {
  /// Root tenant metadata.
  pub tenant: TenantMeta,
  /// Credentials issued for the engines enabled in the bootstrap mask.
  pub credentials: Vec<BootstrapCredential>,
}

/// Engines that receive a root credential during bootstrap, in issuance order.
pub const ROOT_CREDENTIAL_ENGINES: [EngineId; 5] = [
  EngineId::PG,
  EngineId::MARIADB,
  EngineId::ORACLE,
  EngineId::VALKEY,
  EngineId::S3,
];

/// Encodes `AK` plus the 32 uppercase hex digits of the self-routing access key id.
#[must_use]
pub fn format_s3_access_key(tenant_id: TenantId, seq: u32) -> String {
  let id = AccessKeyId::encode(tenant_id, seq);
  let mut out = String::with_capacity(34);
  out.push_str("AK");
  for byte in id.as_bytes() {
    let _ = write!(out, "{byte:02X}");
  }
  out
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Checks whether the atomic root bootstrap transaction completed.
  ///
  /// Uses a single unleased `LATEST` point read (`KvStore::get(..., None, None)`)
  /// rather than opening a timestamped `begin_rel` snapshot, avoiding cold-start
  /// HLC skew false-negatives and historical `read.guard` EC persistence stalls.
  pub async fn is_bootstrap_completed(&self) -> Result<bool> {
    let table = self.rel.table_handle(GlobalAllocRow::TABLE)?;
    let key = GlobalAllocRowKey {
      category: ALLOC_BOOTSTRAP_COMPLETED,
    };
    let shard = key.shard_key();
    let handle = key.to_handle();
    let row_key = table.row_key(&shard, &handle)?;
    let Some(raw) = self.store().get(row_key.as_slice(), None, None).await? else {
      return Ok(false);
    };
    let mut scratch = RowScratch::new();
    let marker: GlobalAllocRow = decode_row_bytes(row_key.as_slice(), &raw, &mut scratch)?;
    Ok(marker.next_id > 0)
  }

  /// Executes the root bootstrap:
  /// 1. Raises every control-plane auto-id floor through `anydb_autoid`
  /// 2. Root `tenant` row (id 1) + route slug
  /// 3. Root admin `db_user` (id 1) + `db_user_pg` + tenant-admin `grant`
  /// 4. One root `credential` row per engine enabled in `engine_mask` (`credential_id` from 1)
  /// 5. `bootstrap_completed` marker (`global_alloc` category 255)
  ///
  /// Items 2-5 commit atomically; the floors are monotonic and raised first so
  /// replaying a partially started bootstrap stays idempotent.
  ///
  /// Fails with [`Error::Conflict`] if any item already exists.
  pub async fn bootstrap_root_atomic(
    &self,
    admin_name: &str,
    cred_kind: u8,
    verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<TenantMeta> {
    self
      .bootstrap_root_with_credentials(admin_name, cred_kind, verifier, engine_mask)
      .await
      .map(|outcome| outcome.tenant)
  }

  /// Executes the atomic root bootstrap and reports every issued root credential.
  pub async fn bootstrap_root_with_credentials(
    &self,
    admin_name: &str,
    cred_kind: u8,
    verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<BootstrapRootOutcome> {
    self
      .bootstrap_root_with_verifiers(admin_name, cred_kind, verifier, verifier, engine_mask)
      .await
  }

  /// Executes the atomic root bootstrap with a dedicated PG credential verifier.
  ///
  /// `pg_verifier` is stored for `EngineId::PG`; every other engine (including
  /// `EngineId::S3`) keeps storing `s3_secret`.
  pub async fn bootstrap_root_with_pg_verifier(
    &self,
    admin_name: &str,
    cred_kind: u8,
    s3_secret: &[u8],
    pg_verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<BootstrapRootOutcome> {
    self
      .bootstrap_root_with_verifiers(admin_name, cred_kind, s3_secret, pg_verifier, engine_mask)
      .await
  }

  async fn bootstrap_root_with_verifiers(
    &self,
    admin_name: &str,
    cred_kind: u8,
    s3_secret: &[u8],
    pg_verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<BootstrapRootOutcome> {
    let cred_engines: Vec<EngineId> = ROOT_CREDENTIAL_ENGINES
      .into_iter()
      .filter(|engine| engine_mask.contains(*engine))
      .collect();
    let next_cred_id = 1u64.saturating_add(cred_engines.len() as u64);
    let floors = [
      (AllocCategory::Tenant, 2),
      (AllocCategory::Principal, 2),
      (AllocCategory::Credential, next_cred_id),
      (AllocCategory::Resource, 1),
      (AllocCategory::Grant, 2),
      (AllocCategory::TriggerError, 1),
      (AllocCategory::Event, 1),
      (AllocCategory::RetireTask, 1),
    ];
    for (category, next_id) in floors {
      self.raise_alloc_floor(category, next_id).await?;
    }
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, TenantRow::TABLE).await?;

    let root_meta = TenantMeta {
      tenant_id: TenantId::ROOT.get(),
      parent_id: TenantId::ROOT.get(),
      ancestor_li: vec![TenantId::ROOT.get()],
      name: String::from("root"),
      route_slug: Some(String::from("root")),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: engine_mask.raw(),
      timeout_ceiling: 60_000,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      home_region: 0,
      jurisdiction_tag: 0,
      jurisdiction_custom: 0,
      default_kek_id: 0,
      created_ms: ts,
      updated_ms: ts,
    };
    let root_row = tenant_meta_into_row(root_meta)?;
    insert_only(&mut txn, &root_row).await?;
    insert_only(
      &mut txn,
      &GlobalRouteRow {
        route_key: slug_route_key("root"),
        tenant_id: TenantId::ROOT.get(),
        engine_id: 0,
        resource_id: 0,
        kind: ROUTE_KIND_TENANT_SLUG,
      },
    )
    .await?;

    let admin_principal = PrincipalRow {
      principal_id: 1,
      tenant_id: TenantId::ROOT.get(),
      name: admin_name.to_owned(),
      kind: 1,
      disabled: false,
      frozen: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &admin_principal).await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id: 1,
        tenant_id: TenantId::ROOT.get(),
        pg_oid: 10,
        can_login: true,
        inherit: true,
        superuser: true,
        can_create_db: true,
        can_create_role: true,
        bypass_rls: true,
        can_replicate: true,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    Self::insert_grant(
      &mut txn,
      &GrantRow {
        grant_id: 1,
        tenant_id: TenantId::ROOT.get(),
        resource_id: None,
        principal_id: 1,
        cap_mask: u64::MAX,
        grantor_id: None,
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;

    let mut credentials = Vec::with_capacity(cred_engines.len());
    for (index, engine_id) in cred_engines.into_iter().enumerate() {
      let credential_id = 1u64.saturating_add(index as u64);
      let access_key = if engine_id == EngineId::S3 {
        let seq = u32::try_from(credential_id)
          .map_err(|_| Error::InvalidRow("credential id exceeds S3 access key range"))?;
        format_s3_access_key(TenantId::ROOT, seq)
      } else {
        admin_name.to_owned()
      };
      let secret = if engine_id == EngineId::PG {
        pg_verifier
      } else {
        s3_secret
      };
      insert_only(
        &mut txn,
        &CredentialRow {
          credential_id,
          tenant_id: TenantId::ROOT.get(),
          principal_id: 1,
          engine_id: engine_id.get(),
          kind: cred_kind,
          cred_key: access_key.clone(),
          verifier: secret.to_vec(),
          created_ms: ts,
          expires_ms: None,
          last_used_ms: None,
          disabled: false,
        },
      )
      .await?;
      credentials.push(BootstrapCredential {
        credential_id,
        engine_id,
        kind: cred_kind,
        access_key,
        secret: secret.to_vec(),
      });
    }

    insert_only(
      &mut txn,
      &GlobalAllocRow {
        category: ALLOC_BOOTSTRAP_COMPLETED,
        next_id: 1,
      },
    )
    .await?;

    txn.commit().await?;
    let root_meta = tenant_meta_from_row(root_row);
    self
      .meta_cache
      .borrow_mut()
      .insert(TenantId::ROOT.get(), root_meta.clone());
    if !self.rule_cache.borrow().contains_key(TenantId::ROOT.get()) {
      self.rule_cache.borrow_mut().insert(
        TenantId::ROOT.get(),
        RuleCacheEntry {
          epoch: Some(root_meta.epoch),
          rules: Vec::new(),
        },
      );
    }
    self.ensure_gate_slot(TenantId::ROOT).await?;
    Ok(BootstrapRootOutcome {
      tenant: root_meta,
      credentials,
    })
  }

  /// Idempotently bootstraps root tenant `1` and global allocators.
  pub async fn bootstrap_root(&self, engine_mask: EngineMask) -> Result<TenantMeta> {
    if self.is_bootstrap_completed().await? {
      let existing = self
        .load_tenant(TenantId::ROOT)
        .await?
        .ok_or(Error::NotFound)?;
      self.prepare_tenant(TenantId::ROOT).await?;
      return Ok(existing);
    }
    match self
      .bootstrap_root_atomic("root", 1, b"", engine_mask)
      .await
    {
      Ok(meta) => Ok(meta),
      Err(Error::Conflict) if self.is_bootstrap_completed().await? => {
        let existing = self
          .load_tenant(TenantId::ROOT)
          .await?
          .ok_or(Error::NotFound)?;
        self.prepare_tenant(TenantId::ROOT).await?;
        Ok(existing)
      }
      Err(err) => Err(err),
    }
  }

  /// Resets or installs the root admin credential and lifts any disabled/frozen flags.
  pub async fn reset_root_credential(
    &self,
    engine_id: EngineId,
    cred_kind: u8,
    verifier: &[u8],
  ) -> Result<()> {
    if !self.is_bootstrap_completed().await? {
      return Err(Error::NotFound);
    }
    let existing = self.credentials_of(TenantId::ROOT, 1, engine_id).await?;
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, PrincipalRow::TABLE).await?;
    let mut admin = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: TenantId::ROOT.get(),
        principal_id: 1,
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    admin.disabled = false;
    admin.frozen = false;
    admin.updated_ms = ts;
    let admin_name = admin.name.clone();
    PrincipalRow::put(&mut txn, &admin).await?;

    let (credential_id, prev_key) = match existing.first() {
      Some(rec) => {
        let row = CredentialRow::get(
          &txn,
          &CredentialRowKey {
            tenant_id: TenantId::ROOT.get(),
            credential_id: rec.credential_id,
          },
        )
        .await?;
        (rec.credential_id, row.map(|found| found.cred_key))
      }
      None => (self.alloc_id(AllocCategory::Credential).await?, None),
    };
    let cred_key = if engine_id == EngineId::S3 {
      match prev_key {
        Some(existing) => existing,
        None => {
          let seq = u32::try_from(credential_id)
            .map_err(|_| Error::InvalidRow("credential id exceeds S3 access key range"))?;
          format_s3_access_key(TenantId::ROOT, seq)
        }
      }
    } else {
      admin_name
    };
    let cred = CredentialRow {
      credential_id,
      tenant_id: TenantId::ROOT.get(),
      principal_id: 1,
      engine_id: engine_id.get(),
      kind: cred_kind,
      cred_key,
      verifier: verifier.to_vec(),
      created_ms: ts,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    CredentialRow::put(&mut txn, &cred).await?;
    txn.commit().await?;
    Ok(())
  }
}
