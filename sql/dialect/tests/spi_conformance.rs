//! Conformance checks for `anydb_spi_sql::SqlDialect` implementations.

use anydb_mock_sql::conformance::check_sql_dialect;
use anydb_spi_sql::{PushdownFeature, SqlDialect as SpiSqlDialect, SqlErr};
use anydb_spi_type::EngineId;
use anydb_sql_dialect::{MariaDbDialect, MariaDbSqlMode, OracleDialect, PgDialect, SpiDialectAdapter};

#[test]
fn real_dialects_pass_spi_conformance() {
  assert_eq!(check_sql_dialect::<PgDialect>(), Ok(()));
  assert_eq!(check_sql_dialect::<MariaDbDialect>(), Ok(()));
  assert_eq!(check_sql_dialect::<OracleDialect>(), Ok(()));
  assert_eq!(check_sql_dialect::<SpiDialectAdapter<PgDialect>>(), Ok(()));
  assert_eq!(
    check_sql_dialect::<SpiDialectAdapter<MariaDbDialect>>(),
    Ok(())
  );
  assert_eq!(
    check_sql_dialect::<SpiDialectAdapter<OracleDialect>>(),
    Ok(())
  );
}

#[test]
fn spi_bridge_preserves_engine_id_and_vendor_codes() {
  assert_eq!(PgDialect::ENGINE, EngineId::PG);
  assert_eq!(MariaDbDialect::ENGINE, EngineId::MARIADB);
  assert_eq!(OracleDialect::ENGINE, EngineId::ORACLE);

  let oracle_diag = <OracleDialect as SpiSqlDialect>::map_error(&SqlErr::syntax("bad", Some(0)));
  assert_eq!(&oracle_diag.sqlstate, b"42601");
  assert_eq!(oracle_diag.vendor_code, 933);

  let maria_diag = <MariaDbDialect as SpiSqlDialect>::map_error(&SqlErr::syntax("bad", Some(0)));
  assert_eq!(&maria_diag.sqlstate, b"42000");
  assert_eq!(maria_diag.vendor_code, 1064);

  let pg_diag = <PgDialect as SpiSqlDialect>::map_error(&SqlErr::syntax("bad", Some(0)));
  assert_eq!(&pg_diag.sqlstate, b"42601");
  assert_eq!(pg_diag.vendor_code, 0);
}

#[test]
fn mariadb_spi_pushdown_honors_mode_flag() {
  let default_flag = u64::from(MariaDbSqlMode::DEFAULT.bits());
  assert!(!<MariaDbDialect as SpiSqlDialect>::pushdown_safe(
    PushdownFeature::ConcatExpr,
    default_flag,
  ));
  let pipes_flag = u64::from((MariaDbSqlMode::DEFAULT | MariaDbSqlMode::PIPES_AS_CONCAT).bits());
  assert!(<MariaDbDialect as SpiSqlDialect>::pushdown_safe(
    PushdownFeature::ConcatExpr,
    pipes_flag,
  ));
}

#[test]
fn spi_reserved_keyword_and_diag_sqlstate_round_trip() {
  assert!(<PgDialect as SpiSqlDialect>::is_reserved_keyword("select"));
  assert!(<OracleDialect as SpiSqlDialect>::is_reserved_keyword(
    "SELECT"
  ));
  let custom = SqlErr::with_sqlstate(*b"42P01", 123, "missing relation");
  let diag = <PgDialect as SpiSqlDialect>::map_error(&custom);
  assert_eq!(&diag.sqlstate, b"42P01");
  assert_eq!(diag.vendor_code, 123);
}
