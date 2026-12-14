//! CLI and `.nt` precedence, legacy-key rejection and validation.

use anydb_base::EngineKind;
use anydb_net::TlsMode;
use anydb_srv::config::{self, FileCfg, configure_cmd};
use clap_args::clap::{ArgMatches, Command};

fn matches(arg_li: &[&str]) -> ArgMatches {
  configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(arg_li)
    .expect("valid arguments")
}

#[test]
fn default_is_documented_value() {
  let cfg =
    config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("empty configuration");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:5432"
  );
  assert_eq!(cfg.admin_listen.to_string(), "127.0.0.1:9187");
  assert_eq!(cfg.engine.worker_core_cnt, 1);
  assert_eq!(cfg.engine.keyspace, "anydb");
  assert_eq!(cfg.engine.default_tenant_timeout.statement_ms, 0);
  assert_eq!(cfg.shutdown_grace_ms, 30_000);
  assert_eq!(cfg.engine.pd_endpoint_li, ["127.0.0.1:2379"]);
}

#[test]
fn cli_overrides_file_and_file_overrides_default() {
  let file: FileCfg = serde_nt::from_str(
    "keyspace_prefix: file_ks\nworker_core_cnt: 3\nautoid:\n  max_entry: 128\n  min_step: 4\n",
  )
  .expect("parse nested text");
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--keyspace-prefix",
      "cli_ks",
      "--autoid-max-entry",
      "64",
    ]),
    file,
  )
  .expect("resolved configuration");
  assert_eq!(cfg.engine.keyspace, "cli_ks");
  assert_eq!(cfg.engine.worker_core_cnt, 3);
  assert_eq!(cfg.engine.autoid.max_entry, 64);
  assert_eq!(cfg.engine.autoid.min_step, 4);
}

#[test]
fn autoid_accepts_only_the_singular_key() {
  let plural = serde_nt::from_str::<FileCfg>("autoid:\n  max_entries: 99\n");
  assert!(plural.is_err(), "the plural key must be rejected");
  let singular: FileCfg = serde_nt::from_str("autoid:\n  max_entry: 99\n").expect("singular key");
  assert_eq!(singular.autoid.expect("singular").max_entry, Some(99));
}

#[test]
fn invalid_value_is_reported() {
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--tls-mode", "sometimes"]),
      FileCfg::default()
    )
    .is_err()
  );
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--keyspace-id", "16777216"]),
      FileCfg::default()
    )
    .is_err()
  );
  assert!(
    config::build_cfg(
      &matches(&["anydb", "--pg-plain-listen", "not-an-address"]),
      FileCfg::default()
    )
    .is_err()
  );
}

#[test]
fn tls_certificate_pair_keeps_the_default_mode() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--tls-cert",
      "server.crt",
      "--tls-key",
      "server.key",
    ]),
    FileCfg::default(),
  )
  .expect("certificate configuration");
  assert_eq!(cfg.engine.tls_mode, TlsMode::Disabled);
}

#[test]
fn explicit_disabled_tls_wins_over_certificate_pair() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--tls-mode",
      "disabled",
      "--tls-cert",
      "server.crt",
      "--tls-key",
      "server.key",
    ]),
    FileCfg::default(),
  )
  .expect("explicit mode is valid");
  assert_eq!(cfg.engine.tls_mode, TlsMode::Disabled);
}

#[test]
fn auto_create_keyspace_accepts_an_explicit_false() {
  let file: FileCfg = serde_nt::from_str("auto_create_keyspace: false\n").expect("nested text");
  let cfg = config::build_cfg(&matches(&["anydb"]), file).expect("file override");
  assert!(!cfg.engine.auto_create_keyspace);

  let cfg = config::build_cfg(
    &matches(&["anydb", "--auto-create-keyspace", "false"]),
    FileCfg::default(),
  )
  .expect("cli override");
  assert!(!cfg.engine.auto_create_keyspace);
}

#[test]
fn multi_engine_sections_resolve_every_listener() {
  let file: FileCfg = serde_nt::from_str(
    "keyspace_prefix: prod\n\
     tls_mode: allow\n\
     tls_cert: server.crt\n\
     tls_key: server.key\n\
     pg:\n  enabled: true\n  plain_listen: 127.0.0.1:15432\n\
     mariadb:\n  enabled: false\n  plain_listen: 127.0.0.1:13306\n\
     oracle:\n  enabled: true\n  plain_listen: 127.0.0.1:11521\n  tls_listen: 127.0.0.1:11522\n\
     valkey:\n  enabled: true\n  plain_listen: 127.0.0.1:16379\n",
  )
  .expect("multi engine nested text");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("resolved configuration");
  assert_eq!(cfg.engine.keyspace, "prod");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:15432"
  );
  let maria = cfg.engine_cfg(EngineKind::MariaDb).expect("maria");
  assert!(!maria.enabled);
  assert_eq!(maria.plain_listen.to_string(), "127.0.0.1:13306");
  let oracle = cfg.engine_cfg(EngineKind::Oracle).expect("oracle");
  assert!(oracle.enabled);
  assert_eq!(
    oracle.tls_listen.expect("oracle tls").to_string(),
    "127.0.0.1:11522"
  );
  let valkey = cfg.engine_cfg(EngineKind::Valkey).expect("valkey");
  assert!(valkey.enabled);
  assert_eq!(valkey.plain_listen.to_string(), "127.0.0.1:16379");
}

#[test]
fn per_engine_cli_flags_override_the_file_section() {
  let file: FileCfg = serde_nt::from_str(
    "pg:\n  plain_listen: 127.0.0.1:15432\n\
     valkey:\n  enabled: false\n  plain_listen: 127.0.0.1:16379\n",
  )
  .expect("multi engine nested text");
  let cfg = config::build_cfg(
    &matches(&[
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:25432",
      "--valkey-enabled",
      "true",
      "--valkey-plain-listen",
      "127.0.0.1:26379",
    ]),
    file,
  )
  .expect("cli override");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:25432"
  );
  let valkey = cfg.engine_cfg(EngineKind::Valkey).expect("valkey");
  assert!(valkey.enabled);
  assert_eq!(valkey.plain_listen.to_string(), "127.0.0.1:26379");
}

#[test]
fn keyspace_prefix_is_the_only_keyspace_source() {
  assert!(
    serde_nt::from_str::<FileCfg>("keyspace: legacy\n").is_err(),
    "the legacy top-level keyspace must be rejected"
  );
  assert!(
    configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd", "--keyspace", "legacy"])
      .is_err(),
    "the singular --keyspace alias must be rejected"
  );

  let cfg = config::build_cfg(
    &matches(&["anydbd", "--keyspace-prefix", "modern"]),
    FileCfg::default(),
  )
  .expect("cli prefix");
  assert_eq!(cfg.engine.keyspace, "modern");

  let cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default prefix");
  assert_eq!(cfg.engine.keyspace, "anydb");
}

#[test]
fn engine_listener_precedence_is_cli_then_file() {
  let file: FileCfg =
    serde_nt::from_str("pg:\n  plain_listen: 127.0.0.1:15432\n").expect("pg section");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("file listener");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:15432"
  );

  let file: FileCfg =
    serde_nt::from_str("pg:\n  plain_listen: 127.0.0.1:15432\n").expect("pg section");
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--pg-plain-listen", "127.0.0.1:25432"]),
    file,
  )
  .expect("generic cli listener");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:25432"
  );

  let file: FileCfg =
    serde_nt::from_str("pg:\n  plain_listen: 127.0.0.1:15432\n").expect("pg section");
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--pg-plain-listen", "127.0.0.1:35432"]),
    file,
  )
  .expect("engine cli listener");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:35432"
  );

  assert!(
    serde_nt::from_str::<FileCfg>("plain_listen: 127.0.0.1:15432\n").is_err(),
    "the PostgreSQL listener belongs in the pg section, not the top level"
  );
}

#[test]
fn duplicate_listener_port_is_rejected() {
  let file: FileCfg = serde_nt::from_str(
    "pg:\n  plain_listen: 127.0.0.1:15432\n\
     valkey:\n  plain_listen: 127.0.0.1:15432\n",
  )
  .expect("duplicate listener");
  assert!(config::build_cfg(&matches(&["anydbd"]), file).is_err());
}

#[test]
fn tls_listener_requires_material_and_a_tls_mode() {
  assert!(
    config::build_cfg(
      &matches(&["anydbd", "--pg-tls-listen", "127.0.0.1:15433"]),
      FileCfg::default(),
    )
    .is_err()
  );
  assert!(
    config::build_cfg(
      &matches(&[
        "anydbd",
        "--tls-mode",
        "disabled",
        "--tls-cert",
        "server.crt",
        "--tls-key",
        "server.key",
        "--pg-tls-listen",
        "127.0.0.1:15433",
      ]),
      FileCfg::default(),
    )
    .is_err()
  );
  let cfg = config::build_cfg(
    &matches(&[
      "anydbd",
      "--tls-mode",
      "allow",
      "--tls-cert",
      "server.crt",
      "--tls-key",
      "server.key",
      "--pg-tls-listen",
      "127.0.0.1:15433",
    ]),
    FileCfg::default(),
  )
  .expect("tls listener");
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .tls_listen
      .expect("tls")
      .to_string(),
    "127.0.0.1:15433"
  );
}

#[test]
fn node_id_and_singular_autoid_flag_are_resolved() {
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--node-id", "7", "--autoid-max-entry", "64"]),
    FileCfg::default(),
  )
  .expect("node configuration");
  assert_eq!(cfg.engine.node_id, Some(7));
  assert_eq!(cfg.engine.autoid.max_entry, 64);
}

#[test]
fn csv_list_is_trimmed() {
  let cfg = config::build_cfg(
    &matches(&[
      "anydb",
      "--pin-cpu-li",
      "0, 2, 4",
      "--pd-endpoint-li",
      " 10.0.0.1:2379 , 10.0.0.2:2379 ",
    ]),
    FileCfg::default(),
  )
  .expect("list configuration");
  assert_eq!(cfg.engine.pin_cpu_li, vec![0, 2, 4]);
  assert_eq!(
    cfg.engine.pd_endpoint_li,
    vec!["10.0.0.1:2379", "10.0.0.2:2379"]
  );
}

#[test]
fn legacy_cli_aliases_are_rejected() {
  for alias in ["--keyspace", "--autoid-max-entries"] {
    assert!(
      configure_cmd(Command::new("anydbd"))
        .try_get_matches_from(["anydbd", alias, "64"])
        .is_err(),
      "the `{alias}` alias must be rejected"
    );
  }
}

#[test]
fn region_bucket_file_key_is_singular() {
  let file: FileCfg = serde_nt::from_str("tikv:\n  enable_region_bucket: false\n")
    .expect("singular region bucket key");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("singular key");
  assert!(!cfg.engine.enable_region_bucket);

  assert!(
    serde_nt::from_str::<FileCfg>("tikv:\n  enable_region_buckets: false\n").is_err(),
    "the plural region bucket key must be rejected"
  );
}

#[test]
fn valkey_section_keeps_its_store_keys_and_singular_spelling() {
  let file: FileCfg = serde_nt::from_str(
    "valkey:\n  enabled: true\n  plain_listen: 127.0.0.1:16379\n  \
     inline_value_max_byte: 2048\n  gc_batch_size: 128\n",
  )
  .expect("valkey section");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("resolved configuration");
  assert_eq!(cfg.valkey.inline_value_max_byte, 2_048);
  assert_eq!(cfg.valkey.gc_batch_size, 128);

  assert!(
    serde_nt::from_str::<FileCfg>("valkey:\n  inline_value_max_bytes: 4096\n").is_err(),
    "the plural inline value bound must be rejected"
  );
}

#[test]
fn postgresql_engine_is_not_required() {
  let file: FileCfg = serde_nt::from_str(
    "pg:\n  enabled: false\nvalkey:\n  enabled: true\n  plain_listen: 127.0.0.1:16379\n",
  )
  .expect("engines without postgresql");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("resolved configuration");
  assert!(!cfg.engine_cfg(EngineKind::Pg).expect("pg").enabled);
  assert!(cfg.engine_cfg(EngineKind::Valkey).expect("valkey").enabled);
  assert_eq!(
    cfg
      .engine_cfg(EngineKind::Pg)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:5432"
  );
}

#[test]
fn release_daemon_rejects_an_empty_pd_endpoint() {
  let err = config::build_cfg(
    &matches(&["anydbd", "--pd-endpoint-li", ""]),
    FileCfg::default(),
  )
  .expect_err("an empty pd_endpoint_li must never resolve a daemon configuration");
  assert!(err.to_string().contains("pd_endpoint_li must not be empty"));
}

#[test]
fn unknown_keys_are_rejected_in_every_section() {
  for text in [
    "unknown_top: 1\n",
    "pg:\n  unknown_engine: 1\n",
    "mariadb:\n  unknown_engine: 1\n",
    "oracle:\n  unknown_engine: 1\n",
    "valkey:\n  unknown_store: 1\n",
    "tikv:\n  unknown_client: 1\n",
    "autoid:\n  unknown_cache: 1\n",
    "usage:\n  unknown_flush: 1\n",
    "cold_store:\n  unknown_store: 1\n",
  ] {
    assert!(
      serde_nt::from_str::<FileCfg>(text).is_err(),
      "unknown key must be rejected: {text:?}"
    );
  }
}

#[test]
fn oracle_is_disabled_until_explicitly_enabled() {
  let cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default engines");
  assert!(!cfg.engine_cfg(EngineKind::Oracle).expect("oracle").enabled);
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--oracle-enabled", "true"]),
    FileCfg::default(),
  )
  .expect("explicit oracle");
  assert!(cfg.engine_cfg(EngineKind::Oracle).expect("oracle").enabled);
}
