//! Tests for listener-driven module enablement and SQL worker role derivation.

use anydb_spi_type::EngineId;
use anydb_srv::{
  config::build_cfg_from_dir_with_mask,
  role::{NodeRole, validate_node_roles},
};

use super::{
  TempDir, TestResult, build_err, cli_parse, empty_matches, full_mask, require_invalid, write_nt,
};

#[test]
fn absent_or_disabled_modules_stay_disabled() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 2\n")?;
  write_nt(
    dir,
    "obj.nt",
    "enabled: false\npool_li:\n  - name: p\n    ec: 0+0\n",
  )?;
  write_nt(dir, "s3.nt", "enabled: false\ninline_max_byte: 0\n")?;
  write_nt(dir, "compact.nt", "enabled: false\npoll_ms: 0\n")?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(!cfg.engine_cfg(EngineId::PG).ok_or("pg")?.enabled);
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Sql));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Obj));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::S3));
  assert!(!cfg.node.enabled_role_li.contains(&NodeRole::Compact));
  assert!(!cfg.node.s3_enabled);
  Ok(())
}

#[test]
fn sql_role_derivation_follows_pg_and_valkey_listeners() -> TestResult {
  for (pg_on, valkey_on) in [(false, false), (true, false), (false, true), (true, true)] {
    let tmp = TempDir::new();
    let dir = tmp.path();
    write_nt(
      dir,
      "node.nt",
      &format!("node_id: 2\ndata_dir: {}\n", dir.join("data").display()),
    )?;
    write_nt(
      dir,
      "pg.nt",
      &format!("enabled: {pg_on}\nplain_listen: 127.0.0.1:0\n"),
    )?;
    write_nt(
      dir,
      "valkey.nt",
      &format!("enabled: {valkey_on}\nplain_listen: 127.0.0.1:0\n"),
    )?;
    let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    assert_eq!(
      cfg.engine_cfg(EngineId::PG).ok_or("pg")?.enabled,
      pg_on,
      "pg={pg_on} valkey={valkey_on}"
    );
    assert_eq!(
      cfg.engine_cfg(EngineId::VALKEY).ok_or("valkey")?.enabled,
      valkey_on,
      "pg={pg_on} valkey={valkey_on}"
    );
    assert_eq!(
      cfg.node.enabled_role_li.contains(&NodeRole::Sql),
      pg_on || valkey_on,
      "sql role mismatch for pg={pg_on} valkey={valkey_on}"
    );
  }
  Ok(())
}

#[test]
fn valkey_only_directory_sql_role_is_validated() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(
    dir,
    "node.nt",
    "node_id: 2\nadmin_listen: 127.0.0.1:0\nkv_enabled: false\n\
     kv_peer_li:\n  - 127.0.0.1:16400\n",
  )?;
  write_nt(dir, "pg.nt", "enabled: false\n")?;
  write_nt(
    dir,
    "valkey.nt",
    "enabled: true\nplain_listen: 127.0.0.1:0\n",
  )?;
  let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  assert!(cfg.node.enabled_role_li.contains(&NodeRole::Sql));
  let roles = validate_node_roles(&cfg, full_mask(), &[])?;
  assert!(roles.sql);

  let mut no_sql = full_mask();
  no_sql.sql = false;
  let uncompiled = build_err(dir, no_sql, "missing role-sql must fail")?;
  require_invalid(&uncompiled, "role `sql`")?;

  let explicit =
    build_cfg_from_dir_with_mask(&cli_parse(&["anydbd", "--roles", "kv"])?, dir, full_mask())?;
  let omitted = validate_node_roles(&explicit, full_mask(), &[])
    .err()
    .ok_or("valkey without sql role must fail")?;
  require_invalid(&omitted, "valkey requires the sql worker role")?;

  write_nt(
    dir,
    "node.nt",
    "node_id: 2\nadmin_listen: 127.0.0.1:0\nkv_enabled: false\n",
  )?;
  let no_backend = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
  let backend_err = validate_node_roles(&no_backend, full_mask(), &[])
    .err()
    .ok_or("valkey sql role without kv backend must fail")?;
  require_invalid(&backend_err, "role-sql requires either local role-kv")?;
  Ok(())
}

#[test]
fn mail_nt_srs_secret_and_loop_fields_validate_in_dir_cfg() -> TestResult {
  let tmp = TempDir::new();
  let dir = tmp.path();
  write_nt(dir, "node.nt", "node_id: 7\n")?;

  let lower_hex: String = (1_u8..=32).map(|b| format!("{b:02x}")).collect();
  let mixed_hex: String = (1_u8..=32)
    .enumerate()
    .map(|(i, b)| {
      if i % 2 == 0 {
        format!("{b:02X}")
      } else {
        format!("{b:02x}")
      }
    })
    .collect();

  // Valid SRS secret, loop-guard fields, and TLS aliases pass dir-cfg validation.
  for mail_body in [
    format!(
      "enabled: true\nhostname: mx.example.test\nports: 2525\n\
       max_internal_forward_hops: 4\nloop_dedup_ttl_ms: 120000\n\
       srs_secret: {lower_hex}\ntls_cert: /tmp/mail.crt\ntls_key: /tmp/mail.key\n"
    ),
    format!(
      "enabled: true\nhostname: mx.example.test\nports: 2525\n\
       srs_secret:   {mixed_hex}  \n"
    ),
    String::from("enabled: true\nhostname: mx.example.test\nports: 2525\nsrs_secret:\n"),
    String::from("enabled: true\nhostname: mx.example.test\nports: 2525\nsrs_secret:    \n"),
  ] {
    write_nt(dir, "mail.nt", &mail_body)?;
    let cfg = build_cfg_from_dir_with_mask(&empty_matches()?, dir, full_mask())?;
    assert!(cfg.node.enabled_role_li.contains(&NodeRole::Mail));
    assert_eq!(cfg.node.mail_enabled, Some(true));
  }

  // Malformed SRS secrets fail closed with Invalid errors mentioning `mail.nt`.
  let long_hex = format!("{lower_hex}aa");
  let bad_char_hex = format!("{}g", &lower_hex[..63]);
  let prefix_64 = format!("0x{}", &lower_hex[..62]);
  let prefix_66 = format!("0x{lower_hex}");
  for bad in [
    &lower_hex[..62],
    &lower_hex[..63],
    long_hex.as_str(),
    bad_char_hex.as_str(),
    prefix_64.as_str(),
    prefix_66.as_str(),
    "not-hex",
  ] {
    write_nt(dir, "mail.nt", &format!("ports: 2525\nsrs_secret: {bad}\n"))?;
    let err = build_err(dir, full_mask(), "invalid mail.nt srs_secret must fail")?;
    require_invalid(&err, "mail.nt")?;
  }

  // All-zero SRS secret is rejected even when `enabled: false`.
  let zero_hex = "0".repeat(64);
  write_nt(
    dir,
    "mail.nt",
    &format!("enabled: false\nports: 2525\nsrs_secret: {zero_hex}\n"),
  )?;
  let zero_err = build_err(dir, full_mask(), "all-zero mail.nt srs_secret must fail")?;
  require_invalid(&zero_err, "all-zero")?;

  // Unknown fields remain rejected by `deny_unknown_fields`.
  write_nt(
    dir,
    "mail.nt",
    &format!("ports: 2525\nsrs_secret_extra: {lower_hex}\n"),
  )?;
  let unknown_err = build_err(dir, full_mask(), "unknown mail.nt field must fail")?;
  require_invalid(&unknown_err, "mail.nt")?;
  Ok(())
}
