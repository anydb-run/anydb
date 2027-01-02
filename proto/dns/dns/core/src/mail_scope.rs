//! Shared mail tenant, `mail_cname_base` scope, and global domain index helpers.

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{
  Handle, RelCatalog, RelErr, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, ShardKey,
  TableSchema, TenantRow, TenantRowKey, decode_row_ref_at, decode_static_row_at, get_bytes, get_u8,
  get_u32,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{ColId, DatabaseId, EngineId, RowScratch, SchemaId, TenantId, cname_slug};
use anydb_store::KvRelEngine;

/// `global_name.kind` tag for normalized mail domain names (`mail_domain.domain_norm`).
pub const GLOBAL_NAME_KIND_MAIL_DOMAIN: u8 = 1;
/// `global_name.kind` tag for encoded mail domain ID slugs (`cname_slug(domain_id)`).
pub const GLOBAL_NAME_KIND_MAIL_DOMAIN_ID: u8 = 2;

/// Closed inheritance scope of a `mail_cname_base` row.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CnameBaseScope {
  /// Platform default CNAME base scope (`0`).
  PlatformDefault = 0,
  /// Tenant-wide global CNAME base scope (`1`).
  TenantGlobal = 1,
  /// Per-domain CNAME base scope (`2`).
  PerDomain = 2,
}

impl TryFrom<u8> for CnameBaseScope {
  type Error = ();

  #[inline]
  fn try_from(value: u8) -> Result<Self, ()> {
    match value {
      0 => Ok(Self::PlatformDefault),
      1 => Ok(Self::TenantGlobal),
      2 => Ok(Self::PerDomain),
      _ => Err(()),
    }
  }
}

/// Resolves `name` from `schema`, returning `Err` with `err` when missing.
#[inline]
pub fn require_col<E>(schema: &TableSchema, name: &str, err: E) -> Result<ColId, E> {
  schema.find_col(name).ok_or(err)
}

/// Cached `ColId` slots for `mail_dkim_key` (34).
#[derive(Debug, Clone, Copy)]
pub struct DkimKeySlotCols {
  /// Slot index column.
  pub slot: ColId,
  /// Algorithm tag column (`DKIM_ALG_RSA2048` / `DKIM_ALG_ED25519`).
  pub alg: ColId,
  /// Monotonic key generation column.
  pub generation: ColId,
  /// Rotation state column.
  pub state: ColId,
  /// Encryption key version column.
  pub enc_key_ver: ColId,
  /// Encrypted secret ciphertext column.
  pub enc_secret: ColId,
}

impl DkimKeySlotCols {
  /// Resolves `mail_dkim_key` column slots from `schema`.
  pub fn from_schema<E>(schema: &TableSchema, mut err: impl FnMut() -> E) -> Result<Self, E> {
    Ok(Self {
      slot: require_col(schema, "slot", err())?,
      alg: require_col(schema, "alg", err())?,
      generation: require_col(schema, "generation", err())?,
      state: require_col(schema, "state", err())?,
      enc_key_ver: require_col(schema, "enc_key_ver", err())?,
      enc_secret: require_col(schema, "enc_secret", err())?,
    })
  }
}

/// Decoded `mail_dkim_key` slot fields shared by authoritative synthesis and DNS verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DkimKeySlotView {
  /// Slot index (`0` or `1`, or `u8::MAX` for a missing placeholder).
  pub slot: u8,
  /// Algorithm tag (`DKIM_ALG_RSA2048` or `DKIM_ALG_ED25519`).
  pub alg: u8,
  /// Monotonic key generation.
  pub generation: u32,
  /// Rotation state constant.
  pub state: u8,
  /// Encryption key version.
  pub enc_key_ver: u32,
  /// Encrypted secret ciphertext blob.
  pub enc_secret: Vec<u8>,
}

impl DkimKeySlotView {
  /// Builds an inactive placeholder for a matching domain without a key row.
  #[must_use]
  pub fn missing() -> Self {
    Self {
      slot: u8::MAX,
      alg: 0,
      generation: 0,
      state: 0,
      enc_key_ver: 0,
      enc_secret: Vec::new(),
    }
  }
}

/// Reads and decodes one `mail_dkim_key` slot row from `txn`.
pub async fn read_dkim_key_slot<T: RelTxn>(
  txn: &T,
  cols: &DkimKeySlotCols,
  tenant_id: TenantId,
  domain_id: u64,
  slot: u8,
) -> RelResult<Option<DkimKeySlotView>> {
  let shard = ShardKey::from_u64(tenant_id.get());
  let handle = dkim_key_handle(domain_id, slot);
  let proj = [
    cols.slot,
    cols.alg,
    cols.generation,
    cols.state,
    cols.enc_key_ver,
    cols.enc_secret,
  ];
  let Some(buf) = txn
    .get(sys_table_id::MAIL_DKIM_KEY, &shard, &handle, &proj)
    .await?
  else {
    return Ok(None);
  };
  let mut scratch = RowScratch::new();
  Ok(Some(decode_row_ref_at(
    sys_table_id::MAIL_DKIM_KEY,
    shard.as_slice(),
    handle.as_slice(),
    buf.val(),
    &mut scratch,
    |row| {
      Ok(DkimKeySlotView {
        slot: get_u8(row, cols.slot)?,
        alg: get_u8(row, cols.alg)?,
        generation: get_u32(row, cols.generation)?,
        state: get_u8(row, cols.state)?,
        enc_key_ver: get_u32(row, cols.enc_key_ver)?,
        enc_secret: get_bytes(row, cols.enc_secret)?.to_vec(),
      })
    },
  )?))
}

/// Builds the primary key handle of one `mail_dkim_key` row.
#[must_use]
pub fn dkim_key_handle(domain_id: u64, slot: u8) -> Handle {
  let mut buf = Vec::with_capacity(9);
  buf.extend_from_slice(&domain_id.to_be_bytes());
  buf.push(slot);
  Handle::new(buf)
}

/// Loads the `TenantRow` of `tenant_id` from `txn`.
pub async fn load_tenant_row<S: KvStore + Clone, T: RelTxn>(
  rel: &KvRelEngine<S>,
  txn: &T,
  tenant_id: TenantId,
) -> RelResult<Option<TenantRow>> {
  if rel.static_schema(sys_table_id::TENANT).is_none() {
    return Err(RelErr::Internal(Box::from(
      "tenant static table is not registered",
    )));
  }
  let key = TenantRowKey {
    tenant_id: tenant_id.get(),
  };
  let shard = key.shard_key();
  let handle = key.to_handle();
  let mut scratch = RowScratch::new();
  let Some(buf) = txn.get(sys_table_id::TENANT, &shard, &handle, &[]).await? else {
    return Ok(None);
  };
  Ok(Some(decode_static_row_at::<TenantRow>(
    sys_table_id::TENANT,
    shard.as_slice(),
    handle.as_slice(),
    buf.val(),
    &mut scratch,
  )?))
}

/// Builds the deduplicated ordered candidate tenants for a `mail_cname_base` lookup.
///
/// With a `TenantRow` the order is owner, intermediate ancestors bottom-up, then root.
/// Without one it optionally falls back to `zone_tenant` before root.
pub fn tenant_candidates(
  owner_tenant: TenantId,
  zone_tenant: Option<TenantId>,
  row: Option<&TenantRow>,
) -> RelResult<Vec<TenantId>> {
  let mut out = vec![owner_tenant];
  match row {
    Some(row) => {
      for raw in row.ancestor_path.iter().rev() {
        let Some(id) = TenantId::new(*raw) else {
          return Err(RelErr::TypeMismatch(Box::from(
            "corrupt tenant ancestor_path",
          )));
        };
        if id != owner_tenant && id != TenantId::ROOT && !out.contains(&id) {
          out.push(id);
        }
      }
    }
    None => {
      if let Some(zone_tenant) = zone_tenant
        && zone_tenant != owner_tenant
        && zone_tenant != TenantId::ROOT
        && !out.contains(&zone_tenant)
      {
        out.push(zone_tenant);
      }
    }
  }
  if !out.contains(&TenantId::ROOT) {
    out.push(TenantId::ROOT);
  }
  Ok(out)
}

/// Enforces `mail_cname_base.scope` for one candidate tenant, failing closed on unknown values.
#[must_use]
pub fn scope_allowed(
  scope: u8,
  candidate: TenantId,
  owner_tenant: TenantId,
  zone_tenant: Option<TenantId>,
  had_row: bool,
) -> bool {
  let Ok(scope) = CnameBaseScope::try_from(scope) else {
    return false;
  };
  if candidate == owner_tenant {
    return true;
  }
  if candidate == TenantId::ROOT {
    return matches!(
      scope,
      CnameBaseScope::PlatformDefault | CnameBaseScope::TenantGlobal
    );
  }
  if had_row {
    scope == CnameBaseScope::TenantGlobal
  } else {
    zone_tenant == Some(candidate)
      && matches!(
        scope,
        CnameBaseScope::PlatformDefault | CnameBaseScope::TenantGlobal
      )
  }
}

fn checked_domain_tenant(tenant_id: u64) -> RelResult<Option<TenantId>> {
  TenantId::new(tenant_id)
    .map(Some)
    .ok_or_else(|| RelErr::TypeMismatch(Box::from("corrupt global_name zero tenant_id")))
}

/// Resolves the owning tenant of a mail domain via the `global_name` (252) index in O(1).
///
/// Probes the `cname_slug(domain_id)` key first so delegated CNAME bases also resolve
/// in one lookup, then falls back to `domain_norm` when `base` names the domain itself.
pub async fn lookup_mail_domain_tenant<S: KvStore + Clone>(
  rel: &KvRelEngine<S>,
  domain_id: u64,
  base: &str,
) -> RelResult<Option<TenantId>> {
  if rel.static_schema(GlobalNameRow::TABLE).is_none() {
    return Err(RelErr::Internal(Box::from(
      "global_name static table is not registered",
    )));
  }
  let txn = rel
    .begin(
      TenantId::ROOT,
      DatabaseId::new(1),
      SchemaId::new(1),
      GlobalNameRow::TABLE,
    )
    .await?;
  let slug_key = GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_MAIL_DOMAIN_ID,
    engine_id: EngineId::MAIL.get(),
    name: cname_slug(domain_id),
  };
  let by_id = GlobalNameRow::get(&txn, &slug_key).await;
  let found = match by_id {
    Ok(Some(row)) if row.subject_id == domain_id => checked_domain_tenant(row.tenant_id),
    Ok(_) => {
      let name_key = GlobalNameRowKey {
        kind: GLOBAL_NAME_KIND_MAIL_DOMAIN,
        engine_id: EngineId::MAIL.get(),
        name: base.to_owned(),
      };
      match GlobalNameRow::get(&txn, &name_key).await {
        Ok(Some(row)) if row.subject_id == domain_id => checked_domain_tenant(row.tenant_id),
        Ok(_) => Ok(None),
        Err(err) => Err(err),
      }
    }
    Err(err) => Err(err),
  };
  let _ = txn.rollback().await;
  found
}
