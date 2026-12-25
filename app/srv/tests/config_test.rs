//! CLI and `.nt` precedence, legacy-key rejection and validation.

use std::path::Path;

use anydb_net::PID_NODE_MASK;
use anydb_runtime::Error as RuntimeErr;
use anydb_spi_type::EngineId;
use anydb_srv::{
  DaemonCfg,
  config::{self, FileCfg, configure_cmd},
  error::Error as SrvError,
  server::cluster_node_id,
};
use clap_args::clap::{ArgMatches, Command};
use hio_conn::TlsMode;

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
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:5432"
  );
  assert_eq!(cfg.admin_listen.to_string(), "127.0.0.1:9100");
  assert_eq!(
    cfg.engine.worker_core_cnt,
    config::default_worker_core_cnt()
  );
  assert!(!cfg.node.s3_enabled);
  assert_eq!(
    cfg.engine_cfg(EngineId::PG).expect("pg").enabled,
    cfg!(feature = "role-sql")
  );
  assert!(!cfg.engine_cfg(EngineId::MARIADB).expect("mariadb").enabled);
  assert!(!cfg.engine_cfg(EngineId::ORACLE).expect("oracle").enabled);
  assert!(!cfg.engine_cfg(EngineId::VALKEY).expect("valkey").enabled);
  assert_eq!(cfg.engine.keyspace, "anydb");
  assert_eq!(cfg.engine.default_org_timeout.statement_ms, 0);
  assert_eq!(cfg.shutdown_grace_ms, 30_000);
  // DEFAULT_USAGE_FLUSH_MS in engine/runtime is the single source.
  assert_eq!(cfg.engine.usage_flush_interval_ms, 120_000);
  assert_eq!(cfg.engine.data_dir, None);
  assert!(cfg.engine.peer_endpoint_li.is_empty());
}

#[test]
fn valkey_memory_limit_policy_is_validated_and_resolved() {
  let cfg = config::build_cfg(
    &matches(&["anydbd"]),
    serde_nt::from_str("valkey:\n  maxmemory: 1048576\n  maxmemory_policy: volatile-ttl\n")
      .expect("valkey section"),
  )
  .expect("memory configuration");
  assert_eq!(cfg.valkey.maxmemory, 1_048_576);
  assert_eq!(cfg.valkey.maxmemory_policy, "volatile-ttl");
  let err = config::build_cfg(
    &matches(&["anydbd"]),
    serde_nt::from_str("valkey:\n  maxmemory_policy: random\n").expect("valkey section"),
  )
  .expect_err("unsupported policy must be rejected");
  assert!(err.to_string().contains("maxmemory_policy"), "{err}");
}

#[test]
fn valkey_notify_keyspace_events_is_parsed_and_validated() {
  let cfg = config::build_cfg(
    &matches(&["anydbd"]),
    serde_nt::from_str("valkey:\n  notify_keyspace_events: KEA\n").expect("valkey section"),
  )
  .expect("notify configuration");
  assert_eq!(cfg.valkey.notify_keyspace_events, String::from("AKE"));
  let err = config::build_cfg(
    &matches(&["anydbd"]),
    serde_nt::from_str("valkey:\n  notify_keyspace_events: Q\n").expect("valkey section"),
  )
  .expect_err("unknown class must be rejected");
  assert!(err.to_string().contains("notify_keyspace_events"), "{err}");
}

#[test]
fn cli_overrides_file_and_file_overrides_default() {
  let file: FileCfg = serde_nt::from_str(
    "keyspace_prefix: file_ks\nusage:\n  flush_interval_ms: 15000\nworker_core_cnt: 3\nautoid:\n  max_entry: 128\n  min_step: 4\n",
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
  assert_eq!(cfg.engine.usage_flush_interval_ms, 15_000);
  assert_eq!(cfg.engine.worker_core_cnt, 3);
  assert_eq!(cfg.engine.autoid.max_entry, 64);
  assert_eq!(cfg.engine.autoid.min_step, 4);
}

#[test]
fn autoid_accepts_only_the_singular_key() {
  let plural = serde_nt::from_str::<FileCfg>("autoid:\n  max_entries: 99\n")
    .expect_err("the plural key must be rejected");
  assert!(plural.to_string().contains("max_entries"), "{plural}");
  let singular: FileCfg = serde_nt::from_str("autoid:\n  max_entry: 99\n").expect("singular key");
  assert_eq!(singular.autoid.expect("singular").max_entry, Some(99));
}

#[test]
fn invalid_value_is_reported() {
  let tls_err = config::build_cfg(
    &matches(&["anydb", "--tls-mode", "sometimes"]),
    FileCfg::default(),
  )
  .expect_err("invalid tls mode must fail");
  assert!(
    matches!(&tls_err, SrvError::Invalid(msg) if msg.contains("tls")),
    "{tls_err}"
  );

  let addr_err = config::build_cfg(
    &matches(&["anydb", "--pg-plain-listen", "not-an-address"]),
    FileCfg::default(),
  )
  .expect_err("invalid address must fail");
  assert!(
    matches!(&addr_err, SrvError::Invalid(msg) if msg.contains("address") || msg.contains("pg-plain-listen")),
    "{addr_err}"
  );
}

#[test]
fn explicit_keyspace_id_option_is_gone() {
  let nt_err = serde_nt::from_str::<FileCfg>("keyspace_id: 7\n")
    .expect_err("the .nt file must reject the removed keyspace_id key");
  assert!(nt_err.to_string().contains("keyspace_id"), "{nt_err}");

  let cli_err = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--keyspace-id", "7"])
    .expect_err("the CLI must reject the removed --keyspace-id option");
  assert!(cli_err.to_string().contains("--keyspace-id"), "{cli_err}");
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
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:15432"
  );
  let maria = cfg.engine_cfg(EngineId::MARIADB).expect("maria");
  assert!(!maria.enabled);
  assert_eq!(maria.plain_listen.to_string(), "127.0.0.1:13306");
  let oracle = cfg.engine_cfg(EngineId::ORACLE).expect("oracle");
  assert!(oracle.enabled);
  assert_eq!(
    oracle.tls_listen.expect("oracle tls").to_string(),
    "127.0.0.1:11522"
  );
  let valkey = cfg.engine_cfg(EngineId::VALKEY).expect("valkey");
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
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:25432"
  );
  let valkey = cfg.engine_cfg(EngineId::VALKEY).expect("valkey");
  assert!(valkey.enabled);
  assert_eq!(valkey.plain_listen.to_string(), "127.0.0.1:26379");
}

#[test]
fn keyspace_prefix_is_the_only_keyspace_source() {
  let legacy_nt = serde_nt::from_str::<FileCfg>("keyspace: legacy\n")
    .expect_err("the legacy top-level keyspace must be rejected");
  assert!(legacy_nt.to_string().contains("keyspace"), "{legacy_nt}");

  let legacy_cli = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--keyspace", "legacy"])
    .expect_err("the singular --keyspace alias must be rejected");
  assert!(
    legacy_cli.to_string().contains("--keyspace"),
    "{legacy_cli}"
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
      .engine_cfg(EngineId::PG)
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
      .engine_cfg(EngineId::PG)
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
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:35432"
  );

  let top_listen_err = serde_nt::from_str::<FileCfg>("plain_listen: 127.0.0.1:15432\n")
    .expect_err("the PostgreSQL listener belongs in the pg section, not the top level");
  assert!(
    top_listen_err.to_string().contains("plain_listen"),
    "{top_listen_err}"
  );
}

#[cfg(feature = "role-sql")]
#[test]
fn duplicate_listener_port_is_rejected() {
  let file: FileCfg = serde_nt::from_str(
    "pg:\n  plain_listen: 127.0.0.1:15432\n\
     valkey:\n  enabled: true\n  plain_listen: 127.0.0.1:15432\n",
  )
  .expect("duplicate listener");
  let err = config::build_cfg(&matches(&["anydbd"]), file).expect_err("duplicate port must fail");
  assert!(
    matches!(&err, SrvError::Invalid(msg) if msg.contains("15432")),
    "{err}"
  );
}

#[cfg(feature = "role-sql")]
#[test]
fn tls_listener_requires_material_and_a_tls_mode() {
  let no_mat = config::build_cfg(
    &matches(&["anydbd", "--pg-tls-listen", "127.0.0.1:15433"]),
    FileCfg::default(),
  )
  .expect_err("tls listener without material must fail");
  assert!(
    matches!(&no_mat, SrvError::Invalid(msg) if msg.contains("tls")),
    "{no_mat}"
  );

  let disabled_err = config::build_cfg(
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
  .expect_err("tls listener with disabled mode must fail");
  assert!(
    matches!(&disabled_err, SrvError::Invalid(msg) if msg.contains("tls")),
    "{disabled_err}"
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
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .tls_listen
      .expect("tls")
      .to_string(),
    "127.0.0.1:15433"
  );
}

fn node_cfg(node_id: Option<u32>) -> DaemonCfg {
  config::build_cfg(
    &matches(&["anydbd"]),
    FileCfg {
      node_id,
      ..FileCfg::default()
    },
  )
  .expect("resolved configuration")
}

#[test]
fn cluster_node_id_preserves_the_full_id_and_requires_a_wire_projection() {
  for id in [1, PID_NODE_MASK, u32::MAX] {
    assert_eq!(cluster_node_id(&node_cfg(Some(id))).expect("valid id"), id);
  }
  let zero_err = cluster_node_id(&node_cfg(Some(0))).expect_err("zero node_id must fail");
  assert!(
    matches!(&zero_err, SrvError::Invalid(msg) if msg.contains("pid projection")),
    "{zero_err}"
  );
  let err = cluster_node_id(&node_cfg(Some(PID_NODE_MASK + 1))).expect_err("empty projection");
  assert!(
    matches!(&err, SrvError::Invalid(msg) if msg.contains("pid projection")),
    "{err}"
  );

  let sampled = cluster_node_id(&node_cfg(None)).expect("sampled node id");
  assert_ne!(sampled & PID_NODE_MASK, 0);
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
      "--peer-endpoint-li",
      " 10.0.0.1:5432 , 10.0.0.2:5432 ",
    ]),
    FileCfg::default(),
  )
  .expect("list configuration");
  assert_eq!(cfg.engine.pin_cpu_li, vec![0, 2, 4]);
  assert_eq!(
    cfg.engine.peer_endpoint_li,
    vec!["10.0.0.1:5432", "10.0.0.2:5432"]
  );
}

#[test]
fn legacy_cli_aliases_are_rejected() {
  for alias in ["--keyspace", "--autoid-max-entries"] {
    let err = configure_cmd(Command::new("anydbd"))
      .try_get_matches_from(["anydbd", alias, "64"])
      .expect_err("legacy alias must be rejected");
    assert!(err.to_string().contains(alias), "{alias}: {err}");
  }
}

#[test]
fn storage_section_resolves_data_dir_and_peer_endpoints() {
  let file: FileCfg = serde_nt::from_str(
    "storage:\n  data_dir: /var/lib/anydb\n  peer_endpoint_li: 10.0.0.1:5432,10.0.0.2:5432\n",
  )
  .expect("storage section");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("storage config");
  assert_eq!(
    cfg.engine.data_dir.as_deref(),
    Some(Path::new("/var/lib/anydb"))
  );
  assert_eq!(
    cfg.engine.peer_endpoint_li,
    vec!["10.0.0.1:5432", "10.0.0.2:5432"]
  );
}

#[test]
fn max_databases_defaults_to_unbounded_and_accepts_a_bound() {
  let cfg =
    config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default configuration");
  assert_eq!(cfg.valkey.max_databases, 0);

  let file: FileCfg = serde_nt::from_str("valkey:\n  max_databases: 16\n").expect("valkey bound");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("bounded configuration");
  assert_eq!(cfg.valkey.max_databases, 16);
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

  let plural_err = serde_nt::from_str::<FileCfg>("valkey:\n  inline_value_max_bytes: 4096\n")
    .expect_err("the plural inline value bound must be rejected");
  assert!(
    plural_err.to_string().contains("inline_value_max_bytes"),
    "{plural_err}"
  );
}

#[test]
fn postgresql_engine_is_not_required() {
  let file: FileCfg = serde_nt::from_str(
    "pg:\n  enabled: false\nvalkey:\n  enabled: true\n  plain_listen: 127.0.0.1:16379\n",
  )
  .expect("engines without postgresql");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("resolved configuration");
  assert!(!cfg.engine_cfg(EngineId::PG).expect("pg").enabled);
  assert!(cfg.engine_cfg(EngineId::VALKEY).expect("valkey").enabled);
  assert_eq!(
    cfg
      .engine_cfg(EngineId::PG)
      .expect("pg")
      .plain_listen
      .to_string(),
    "127.0.0.1:5432"
  );
}

#[test]
fn single_node_defaults_to_empty_peer_endpoints() {
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--peer-endpoint-li", ""]),
    FileCfg::default(),
  )
  .expect("empty peer endpoints must be allowed for single-node runs");
  assert!(cfg.engine.peer_endpoint_li.is_empty());
}

#[test]
fn unknown_keys_are_rejected_in_every_section() {
  for (text, key) in [
    ("unknown_top: 1\n", "unknown_top"),
    ("pg:\n  unknown_engine: 1\n", "unknown_engine"),
    ("mariadb:\n  unknown_engine: 1\n", "unknown_engine"),
    ("oracle:\n  unknown_engine: 1\n", "unknown_engine"),
    ("valkey:\n  unknown_store: 1\n", "unknown_store"),
    ("storage:\n  unknown_client: 1\n", "unknown_client"),
    ("tikv:\n  enable_region_bucket: false\n", "tikv"),
    ("autoid:\n  unknown_cache: 1\n", "unknown_cache"),
    ("usage:\n  unknown_flush: 1\n", "unknown_flush"),
    ("cold_store:\n  unknown_store: 1\n", "cold_store"),
  ] {
    let err = serde_nt::from_str::<FileCfg>(text).expect_err("unknown key must be rejected");
    assert!(err.to_string().contains(key), "{text:?}: {err}");
  }
}

#[test]
fn oracle_is_disabled_until_explicitly_enabled() {
  let cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default engines");
  assert!(!cfg.engine_cfg(EngineId::ORACLE).expect("oracle").enabled);
  let cfg = config::build_cfg(
    &matches(&["anydbd", "--oracle-enabled", "true"]),
    FileCfg::default(),
  )
  .expect("explicit oracle");
  assert!(cfg.engine_cfg(EngineId::ORACLE).expect("oracle").enabled);
}

#[test]
fn resource_groups_resolve_from_cli_file_and_defaults() {
  let cfg = config::build_cfg(&matches(&["anydbd"]), FileCfg::default()).expect("default groups");
  assert_eq!(cfg.engine.resource_group_external, "anydb_external");
  assert_eq!(cfg.engine.resource_group_internal, "anydb_internal");

  let file: FileCfg = serde_nt::from_str(
    "storage:\n  resource_group_external: file_ext\n  resource_group_internal: file_int\n",
  )
  .expect("storage section");
  let cfg = config::build_cfg(
    &matches(&[
      "anydbd",
      "--resource-group-external",
      "cli_ext",
      "--resource-group-internal",
      "cli_int",
    ]),
    file,
  )
  .expect("cli overrides file");
  assert_eq!(cfg.engine.resource_group_external, "cli_ext");
  assert_eq!(cfg.engine.resource_group_internal, "cli_int");
}

#[test]
fn unusable_resource_groups_are_rejected_at_startup() {
  let default_err = config::build_cfg(
    &matches(&["anydbd", "--resource-group-external", "default"]),
    FileCfg::default(),
  )
  .expect_err("default group must be rejected");
  assert!(
    matches!(
      &default_err,
      SrvError::Runtime(RuntimeErr::Config(msg)) if msg.contains("resource_group")
    ),
    "{default_err}"
  );

  let dup_err = config::build_cfg(
    &matches(&[
      "anydbd",
      "--resource-group-external",
      "shared",
      "--resource-group-internal",
      "shared",
    ]),
    FileCfg::default(),
  )
  .expect_err("identical groups must be rejected");
  assert!(
    matches!(
      &dup_err,
      SrvError::Runtime(RuntimeErr::Config(msg)) if msg.contains("resource_group")
    ),
    "{dup_err}"
  );
}

#[test]
fn client_style_resource_group_override_is_rejected() {
  let nt_err = serde_nt::from_str::<FileCfg>("resource_group: client_pick\n")
    .expect_err("a generic resource group field must not reach the server configuration");
  assert!(nt_err.to_string().contains("resource_group"), "{nt_err}");

  let cli_err = configure_cmd(Command::new("anydbd"))
    .try_get_matches_from(["anydbd", "--resource-group", "client_pick"])
    .expect_err("only the server-side external/internal groups are configurable");
  assert!(
    cli_err.to_string().contains("--resource-group"),
    "{cli_err}"
  );
}

#[test]
fn option_a_generated_srv_nt_schema_parses_cleanly() {
  let raw_nt = "\
node_id: 1
data_dir: /var/lib/anydb/srv
uds_dir: /run/anydb
conf_dir: /etc/anydb
admin_listen: 127.0.0.1:9100
worker_core_cnt: 6
pin_cpu_li: 1,2,3,4,5,6,7
pg:
  enabled: true
  plain_listen: 0.0.0.0:5432
role_li:
  - sql
  - kv
  - obj
  - s3
  - consensus
  - worker
  - cron
  - compact
node:
  peer_listen: 127.0.0.1:9000
  s3_listen: 0.0.0.0:9010
  s3_enabled: true
  dns_enabled: false
  mail_enabled: false
  nvme_li:
    -
      path: /dev/anydb/raw0
      ec_k: 4
      ec_m: 2
    -
      path: /dev/anydb/raw1
      ec_k: 4
      ec_m: 2
  kv_peer_li:
    - 127.0.0.1:9000
    - 127.0.0.2:9000
    - 127.0.0.3:9000
  obj_peer_li:
    - 127.0.0.1:9001
    - 127.0.0.2:9001
    - 127.0.0.3:9001
  consensus_peer_li:
    - 1@127.0.0.1:9002
    - 2@127.0.0.2:9002
    - 3@127.0.0.3:9002
";
  let file: FileCfg = serde_nt::from_str(raw_nt).expect("parse Option A srv.nt");
  let cfg = config::build_cfg(&matches(&["anydbd"]), file).expect("build Option A DaemonCfg");
  assert_eq!(cfg.engine.worker_core_cnt, 6);
  assert_eq!(cfg.engine.pin_cpu_li, vec![1, 2, 3, 4, 5, 6, 7]);
  assert_eq!(cfg.node.nvme_li.len(), 2);
  assert_eq!(cfg.node.nvme_li[0].path, Path::new("/dev/anydb/raw0"));
  assert_eq!(cfg.node.nvme_li[1].path, Path::new("/dev/anydb/raw1"));
  assert_eq!(cfg.node.nvme_li[0].ec_k, 4);
  assert_eq!(cfg.node.nvme_li[0].ec_m, 2);
  assert_eq!(cfg.node.consensus_peer_li.len(), 3);
  assert_eq!(cfg.node.obj_peer_li.len(), 3);
  assert_eq!(cfg.node.kv_peer_li.len(), 3);
}
