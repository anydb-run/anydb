//! Boundary regression tests for `cron_run` primary-key scan bounds.

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_expr::BinaryOp;
use anydb_pg_engine::sql::static_cron_run_bounds;
use anydb_spi_rel::ordkey;
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

fn run_meta() -> TableMeta {
  let column_li = vec![
    ColumnMeta::new(ColId::new(1), "job_id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "fire_sec", SqlType::Int8),
  ];
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: LocalHipStr::from("cron_run"),
    pg_oid: 1,
    phys_table_id: 0,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn ctx(
  meta: &TableMeta,
  eq_li: &[(ColId, OwnedDatum)],
  range_li: &[(ColId, BinaryOp, OwnedDatum)],
) -> (Vec<u8>, Option<Vec<u8>>) {
  static_cron_run_bounds(meta, eq_li, range_li)
}

fn job_key(job: u64) -> Vec<u8> {
  ordkey::encode_u64_arr(job).to_vec()
}

fn fire_key(job: u64, fire: i64) -> Vec<u8> {
  let mut key = job_key(job);
  key.extend_from_slice(&ordkey::encode_i64_arr(fire));
  key
}

#[test]
fn cron_bounds_fire_edge_values() {
  let meta = run_meta();
  let job = ColId::new(1);
  let fire = ColId::new(2);

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Gt, OwnedDatum::Int8(i64::MAX))],
  );
  assert_eq!((start, stop), (Vec::new(), Some(Vec::new())));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Gt, OwnedDatum::Int8(-2))],
  );
  assert_eq!(start, fire_key(5, -1));
  assert_eq!(stop, ordkey::prefix_end(&job_key(5)));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Ge, OwnedDatum::Int8(i64::MIN))],
  );
  assert_eq!(start, fire_key(5, i64::MIN));
  assert_eq!(stop, ordkey::prefix_end(&job_key(5)));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Lt, OwnedDatum::Int8(i64::MIN))],
  );
  assert_eq!(start, job_key(5));
  assert_eq!(stop, Some(fire_key(5, i64::MIN)));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Le, OwnedDatum::Int8(i64::MAX))],
  );
  assert_eq!(start, job_key(5));
  assert_eq!(stop, ordkey::prefix_end(&job_key(5)));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Int8(5))],
    &[(fire, BinaryOp::Eq, OwnedDatum::Int8(i64::MAX))],
  );
  assert_eq!(start, fire_key(5, i64::MAX));
  assert_eq!(stop, ordkey::prefix_end(&job_key(5)));
}

#[test]
fn cron_bounds_job_max_and_prefix_end_none() {
  let meta = run_meta();
  let job = ColId::new(1);

  let (start, stop) = ctx(&meta, &[(job, OwnedDatum::Uint8(u64::MAX))], &[]);
  assert_eq!(start, vec![u8::MAX; 8]);
  assert_eq!(stop, None);

  let (start, stop) = ctx(
    &meta,
    &[],
    &[(job, BinaryOp::Gt, OwnedDatum::Uint8(u64::MAX))],
  );
  assert_eq!((start, stop), (Vec::new(), Some(Vec::new())));

  let (start, stop) = ctx(
    &meta,
    &[],
    &[(job, BinaryOp::Ge, OwnedDatum::Uint8(u64::MAX))],
  );
  assert_eq!(start, vec![u8::MAX; 8]);
  assert_eq!(stop, None);
}

#[test]
fn cron_bounds_cross_job_pagination() {
  let meta = run_meta();
  let job = ColId::new(1);
  let fire = ColId::new(2);

  let (start, stop) = ctx(&meta, &[], &[(job, BinaryOp::Gt, OwnedDatum::Uint8(7))]);
  assert_eq!(start, job_key(8));
  assert_eq!(stop, None);

  let (start, stop) = ctx(&meta, &[], &[(job, BinaryOp::Lt, OwnedDatum::Uint8(9))]);
  assert!(start.is_empty());
  assert_eq!(stop, Some(job_key(9)));

  let (start, stop) = ctx(&meta, &[], &[(job, BinaryOp::Le, OwnedDatum::Uint8(8))]);
  assert!(start.is_empty());
  assert_eq!(stop, Some(job_key(9)));

  let (start, stop) = ctx(
    &meta,
    &[(job, OwnedDatum::Uint8(8))],
    &[(fire, BinaryOp::Gt, OwnedDatum::Int8(100))],
  );
  assert_eq!(start, fire_key(8, 101));
  assert_eq!(stop, ordkey::prefix_end(&job_key(8)));
}
