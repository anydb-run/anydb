//! SQL generation coverage for the direct PostgreSQL token commands.

use anydb_cli::sql::{TokenCreateOption, token_ls, token_new, token_revoke};
use anydb_spi_tenant::CAP_TENANT_ADMIN;

#[test]
fn token_sql_uses_noun_first_single_names() {
  assert_eq!(
    token_new(&TokenCreateOption::default()),
    "SELECT anydb.token_new()"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('ci')"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      cap_mask: Some(7),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('ci', 7)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      engine_mask: Some(5),
      cap_mask: Some(7),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('ci', 5, 7)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      resource_id: Some(9),
      expires_ms: Some(100),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('ci', 1, 0, 9, 100)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      resource_id: Some(0),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('ci', 1, 0, 0, NULL)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("ci"),
      principal_id: Some(2),
      engine_mask: Some(5),
      cap_mask: Some(7),
      resource_id: Some(9),
      expires_ms: Some(100),
    }),
    "SELECT anydb.token_new(2, 'ci', 5, 7, 9, 100)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("o'k"),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('o''k')"
  );
  assert_eq!(token_ls(None), "SELECT anydb.token_ls()");
  assert_eq!(token_ls(Some(2)), "SELECT anydb.token_ls(2)");
  assert_eq!(token_revoke(11), "SELECT anydb.token_revoke(11)");
}

#[test]
fn token_sql_preserves_high_bit_masks_via_signed_bigint() {
  assert_eq!(CAP_TENANT_ADMIN, 1_u64 << 63);
  assert_eq!((CAP_TENANT_ADMIN as i64) as u64, CAP_TENANT_ADMIN);
  assert_eq!((u64::MAX as i64) as u64, u64::MAX);

  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("admin"),
      cap_mask: Some(CAP_TENANT_ADMIN),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('admin', (-9223372036854775808)::bigint)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("all"),
      engine_mask: Some(u64::MAX),
      cap_mask: Some(u64::MAX),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('all', (-1)::bigint, (-1)::bigint)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("max_signed"),
      cap_mask: Some(i64::MAX as u64),
      ..TokenCreateOption::default()
    }),
    "SELECT anydb.token_new('max_signed', 9223372036854775807)"
  );
  assert_eq!(
    token_new(&TokenCreateOption {
      label: Some("admin_full"),
      principal_id: Some(2),
      engine_mask: Some(1_u64 << 63),
      cap_mask: Some(CAP_TENANT_ADMIN | 7),
      resource_id: Some(9),
      expires_ms: Some(100),
    }),
    "SELECT anydb.token_new(2, 'admin_full', (-9223372036854775808)::bigint, (-9223372036854775801)::bigint, 9, 100)"
  );
}
