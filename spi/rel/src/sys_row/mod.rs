//! Protocol-neutral R03 shared control-plane table models (`tenant`, `resource`, `trigger_rule`).
//!
//! These static schemas, primary keys, and row codecs live at the `spi/rel`
//! layer so storage/layout crates such as `anydb_obj_s3` can address control-plane
//! tables without depending upward on `anydb_rel_sys`.

mod resource;
mod tenant;
mod trigger_rule;

use anydb_spi_type::{ColId, Datum, DecodedRow};
pub use resource::{
  RESOURCE_SCHEMA, RESOURCE_STATE_ACTIVE, RESOURCE_STATE_PROVISIONING, RESOURCE_STATE_RETIRED,
  RESOURCE_STATE_RETIRING, ResourceRow, ResourceRowKey,
};
pub use tenant::{TENANT_SCHEMA, TenantRow, TenantRowKey};
pub use trigger_rule::{TRIGGER_RULE_SCHEMA, TriggerRuleRecord, TriggerRuleRecordKey};

use crate::{RelErr, RelResult, decode_u64_array};

#[inline]
pub(super) fn decode_int_handle(bytes: &[u8]) -> RelResult<u64> {
  let arr: [u8; 8] = bytes
    .try_into()
    .map_err(|_| RelErr::TypeMismatch(Box::from("expected 8-byte int handle")))?;
  Ok(u64::from_be_bytes(arr) ^ (1_u64 << 63))
}

#[inline]
fn missing_col(name: &str) -> RelErr {
  RelErr::TypeMismatch(Box::from(format!("missing column {name}")))
}

#[inline]
fn mismatch_col(name: &str) -> RelErr {
  RelErr::TypeMismatch(Box::from(format!("type mismatch for column {name}")))
}

pub(super) fn col_u64(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<u64> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Uint8(val) => Ok(val),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_opt_u64(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<Option<u64>> {
  match row.get(ColId::new(col_id)) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Uint8(val)) => Ok(Some(val)),
    Some(_) => Err(mismatch_col(name)),
  }
}

pub(super) fn col_u32(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<u32> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Uint4(val) => Ok(val),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_u16(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<u16> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Uint2(val) => Ok(val),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_u8(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<u8> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Uint1(val) => Ok(val),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_bool(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<bool> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Bool(val) => Ok(val),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_str(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<String> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Text(val) => Ok(val.to_owned()),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_opt_str(
  row: &DecodedRow<'_>,
  col_id: u32,
  name: &str,
) -> RelResult<Option<String>> {
  match row.get(ColId::new(col_id)) {
    None | Some(Datum::Null) => Ok(None),
    Some(Datum::Text(val)) => Ok(Some(val.to_owned())),
    Some(_) => Err(mismatch_col(name)),
  }
}

pub(super) fn col_bytes(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<Vec<u8>> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Bytea(val) => Ok(val.to_vec()),
    _ => Err(mismatch_col(name)),
  }
}

pub(super) fn col_u64_arr(row: &DecodedRow<'_>, col_id: u32, name: &str) -> RelResult<Vec<u64>> {
  match row
    .get(ColId::new(col_id))
    .ok_or_else(|| missing_col(name))?
  {
    Datum::Array(arr) => decode_u64_array(arr.as_bytes()),
    _ => Err(mismatch_col(name)),
  }
}
