//! LA5_60 regression test: mail relational serialization errors map to 40001.

use anydb_pg_engine::mail_map_rel;
use anydb_spi_rel::RelErr;

#[test]
fn serialization_error_maps_to_40001() {
  let err = mail_map_rel(RelErr::Serialization(Box::from("shard fence unavailable")));
  assert_eq!(err.sqlstate, "40001");
}
