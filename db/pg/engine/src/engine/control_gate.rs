//! Shared tenant-admin gate for built-in control-plane SQL extensions.

use anydb_base::now_ms;
use anydb_rel_sys::GrantRow;
use anydb_spi_kv::KvStore;
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_rel::{RelCatalog, RelRow};
use anydb_spi_tenant::CAP_TENANT_ADMIN;
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, OwnedJsonb, PrincipalId, SchemaId, TenantId};
use anydb_store::KvRelEngine;

use crate::static_rel::mail_views::jsonb_from_str;

/// Returns whether `principal_id` holds a live `CAP_TENANT_ADMIN` grant in `tenant_id`.
pub(crate) async fn tenant_admin_allowed<B: KvStore + Clone + 'static>(
  rel_catalog: &KvRelEngine<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  principal_id: PrincipalId,
) -> Result<bool, String> {
  if rel_catalog.static_schema(GrantRow::TABLE).is_none() {
    return Ok(false);
  }
  let txn = rel_catalog
    .begin(tenant_id, db_id, SchemaId::new(0), GrantRow::TABLE)
    .await
    .map_err(|err| err.to_string())?;
  let now = now_ms();
  let grant = GrantRow::lookup(&txn, tenant_id.get(), None, principal_id.get())
    .await
    .map_err(|err| err.to_string())?;
  Ok(grant.is_some_and(|grant| {
    grant.expires_ms.is_none_or(|exp| exp > now) && (grant.cap_mask & CAP_TENANT_ADMIN) != 0
  }))
}

/// Encodes a control-plane JSON string result into `OwnedDatum::Jsonb`,
/// mapping parse failures to `XX000` and backend errors through `map_err`.
pub(crate) fn jsonb_result<E>(
  res: Result<String, E>,
  map_err: impl FnOnce(E) -> (&'static str, Box<str>),
) -> PluginResult<OwnedDatum> {
  match res {
    Ok(json) => {
      let doc = jsonb_from_str(&json).map_err(|msg| PluginErr::diag("XX000", msg))?;
      Ok(OwnedDatum::Jsonb(OwnedJsonb::from(doc.as_bytes().to_vec())))
    }
    Err(err) => {
      let (sqlstate, message) = map_err(err);
      Err(PluginErr::diag(sqlstate, message))
    }
  }
}

/// Widens any integer `Datum` into `i64`, rejecting `Uint8` values above `i64::MAX`.
pub(crate) fn datum_i64(datum: Datum<'_>) -> Option<i64> {
  match datum {
    Datum::Int1(value) => Some(i64::from(value)),
    Datum::Int2(value) => Some(i64::from(value)),
    Datum::Int4(value) => Some(i64::from(value)),
    Datum::Int8(value) => Some(value),
    Datum::Uint1(value) => Some(i64::from(value)),
    Datum::Uint2(value) => Some(i64::from(value)),
    Datum::Uint4(value) => Some(i64::from(value)),
    Datum::Uint8(value) => i64::try_from(value).ok(),
    _ => None,
  }
}
