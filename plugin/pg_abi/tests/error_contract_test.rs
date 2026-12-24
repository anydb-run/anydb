//! Boundary checks for the shared PostgreSQL OID and diagnostic contracts.
//!
//! `plugin/pg_abi` owns and shares these contracts directly without the
//! dialect `db/pg/err` crate, so this suite pins the moved values and error
//! mappings at the plugin boundary.

use anydb_pg_abi::{AbiError, Oid, OidMap, PG_ERR_TABLE, PgDiag, lookup_condition};
use anydb_plugin_core::{
  err_sqlstate,
  sqlstate::{
    SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_OUT_OF_MEMORY,
    SQLSTATE_PROGRAM_LIMIT_EXCEEDED, SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_UNDEFINED_OBJECT,
  },
};
use anydb_spi_plugin::PluginErr;
use anydb_spi_type::SqlType;

#[test]
fn oid_contract_resolves_from_base_without_dialect_crate() {
  assert_eq!(OidMap::oid(SqlType::Int4), Oid(OidMap::INT4));
  assert_eq!(OidMap::from_oid(Oid(OidMap::TEXT)), Some(SqlType::Text));
  assert_eq!(OidMap::from_oid(Oid(999_999)), None);
}

#[test]
fn sqlstate_catalogue_and_diag_alias_are_shared_from_base() {
  assert_eq!(
    lookup_condition(SQLSTATE_INVALID_PARAMETER_VALUE),
    Some("invalid_parameter_value")
  );
  assert_eq!(
    lookup_condition(SQLSTATE_STATEMENT_TOO_COMPLEX),
    Some("statement_too_complex")
  );
  assert_eq!(
    lookup_condition(SQLSTATE_OUT_OF_MEMORY),
    Some("out_of_memory")
  );
  assert!(
    PG_ERR_TABLE
      .iter()
      .any(|entry| entry.sqlstate == SQLSTATE_INVALID_PARAMETER_VALUE)
  );
  let diag: PgDiag = PgDiag::new(SQLSTATE_INVALID_PARAMETER_VALUE, "boundary");
  assert_eq!(diag.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[test]
fn pg_abi_error_uses_the_base_sqlstate_contract() {
  let case_li = [
    (
      AbiError::UnsupportedType(String::from("unsupported")),
      SQLSTATE_FEATURE_NOT_SUPPORTED,
    ),
    (
      AbiError::Guc(String::from("invalid guc")),
      SQLSTATE_INVALID_PARAMETER_VALUE,
    ),
    (
      AbiError::Memory(String::from("out of memory")),
      SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    ),
    (
      AbiError::DynamicLoad(String::from("missing library")),
      SQLSTATE_UNDEFINED_OBJECT,
    ),
  ];
  for (err, want_sqlstate) in case_li {
    let diag: PluginErr = err.into();
    assert_eq!(err_sqlstate(&diag), want_sqlstate);
  }
}

#[test]
fn pg_diag_round_trips_through_abi_error() {
  let diag = Box::new(PgDiag::new(SQLSTATE_STATEMENT_TOO_COMPLEX, "stack depth"));
  let err = AbiError::PgError(diag);
  let plugin_err: PluginErr = err.into();
  assert_eq!(err_sqlstate(&plugin_err), SQLSTATE_STATEMENT_TOO_COMPLEX);
}
