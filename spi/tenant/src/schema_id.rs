//! Canonical reserved static `TableId` registry (`1..=4095`) defined by R03.

pub mod sys_table_id {
  //! Reserved static table identifiers shared across control plane and protocol frontends.

  use anydb_spi_type::TableId;

  /// Tenant tree metadata table.
  pub const TENANT: TableId = TableId::new(1);
  /// Login principal table.
  pub const PRINCIPAL: TableId = TableId::new(2);
  /// Protocol credential binding table.
  pub const CREDENTIAL: TableId = TableId::new(3);
  /// Unified resource directory table.
  pub const RESOURCE: TableId = TableId::new(4);
  /// Resource grant table.
  pub const GRANT: TableId = TableId::new(5);
  /// Per-core usage delta table.
  pub const USAGE_DELTA: TableId = TableId::new(6);
  /// Legacy alias of [`USAGE_DELTA`] retained while control-plane callers migrate.
  pub const USAGE: TableId = USAGE_DELTA;
  /// Trigger rule table.
  pub const TRIGGER_RULE: TableId = TableId::new(7);
  /// Trigger error table.
  pub const TRIGGER_ERROR: TableId = TableId::new(8);
  /// Parent-to-child tenant directory table.
  pub const TENANT_CHILD: TableId = TableId::new(9);
  /// Tenant retirement task table.
  pub const TENANT_RETIRE_TASK: TableId = TableId::new(10);
  /// PostgreSQL-specific principal attributes table.
  pub const PRINCIPAL_PG: TableId = TableId::new(11);
  /// Periodic usage rollup summary table.
  pub const USAGE_ROLLUP: TableId = TableId::new(12);
  /// Published usage manifest table.
  pub const USAGE_PUB: TableId = TableId::new(13);
  /// Principal role membership table.
  pub const PRINCIPAL_MEMBER: TableId = TableId::new(15);
  /// Authoritative DNS zone table.
  pub const DNS_ZONE: TableId = TableId::new(16);
  /// Authoritative DNS record table.
  pub const DNS_RECORD: TableId = TableId::new(17);
  /// Root and tenant mail CNAME base table.
  pub const MAIL_CNAME_BASE: TableId = TableId::new(18);
  /// Cron job definition table.
  pub const CRON_JOB: TableId = TableId::new(20);
  /// Cron execution history table.
  pub const CRON_RUN: TableId = TableId::new(21);
  /// PostgreSQL database extension attributes table.
  pub const DATABASE_EXT: TableId = TableId::new(22);
  /// Metadata storage usage delta table.
  pub const USAGE_META_DELTA: TableId = TableId::new(23);
  /// Mail domain configuration table.
  pub const MAIL_DOMAIN: TableId = TableId::new(32);
  /// Mail domain verification state table.
  pub const MAIL_DOMAIN_CHECK: TableId = TableId::new(33);
  /// Mail DKIM key slot table.
  pub const MAIL_DKIM_KEY: TableId = TableId::new(34);
  /// Mail account table.
  pub const MAIL_ACCOUNT: TableId = TableId::new(35);
  /// Mail route rule table.
  pub const MAIL_ROUTE_RULE: TableId = TableId::new(36);
  /// Mail message table.
  pub const MAIL_MESSAGE: TableId = TableId::new(37);
  /// Mail attachment table.
  pub const MAIL_ATTACHMENT: TableId = TableId::new(38);
  /// Mail outbox table.
  pub const MAIL_OUTBOX: TableId = TableId::new(39);
  /// Mail host IP report table.
  pub const MAIL_HOST_IP: TableId = TableId::new(40);
  /// Mail host health table.
  pub const MAIL_HOST_HEALTH: TableId = TableId::new(41);
  /// Mail IP pool table.
  pub const MAIL_IP_POOL: TableId = TableId::new(42);
  /// Mail IP pool member table.
  pub const MAIL_IP_POOL_MEMBER: TableId = TableId::new(43);
  /// Mail IPv6 lease table.
  pub const MAIL_V6_LEASE: TableId = TableId::new(44);
  /// Transactional trigger outbox table.
  pub const OUTBOX: TableId = TableId::new(99);
  /// DNS allocator table.
  pub const DNS_ALLOC: TableId = TableId::new(248);
  /// Mail allocator table.
  pub const MAIL_ALLOC: TableId = TableId::new(249);
  /// Global sequence allocator table.
  pub const GLOBAL_ALLOC: TableId = TableId::new(250);
  /// Global custom-domain and external route lookup table.
  pub const GLOBAL_ROUTE: TableId = TableId::new(251);
  /// Global unique name lookup table.
  pub const GLOBAL_NAME: TableId = TableId::new(252);

  /// Complete ordered list of reserved static control-plane table identifiers.
  pub const ALL: &[TableId] = &[
    TENANT,
    PRINCIPAL,
    CREDENTIAL,
    RESOURCE,
    GRANT,
    USAGE_DELTA,
    TRIGGER_RULE,
    TRIGGER_ERROR,
    TENANT_CHILD,
    TENANT_RETIRE_TASK,
    PRINCIPAL_PG,
    USAGE_ROLLUP,
    USAGE_PUB,
    PRINCIPAL_MEMBER,
    DNS_ZONE,
    DNS_RECORD,
    MAIL_CNAME_BASE,
    CRON_JOB,
    CRON_RUN,
    DATABASE_EXT,
    USAGE_META_DELTA,
    MAIL_DOMAIN,
    MAIL_DOMAIN_CHECK,
    MAIL_DKIM_KEY,
    MAIL_ACCOUNT,
    MAIL_ROUTE_RULE,
    MAIL_MESSAGE,
    MAIL_ATTACHMENT,
    MAIL_OUTBOX,
    MAIL_HOST_IP,
    MAIL_HOST_HEALTH,
    MAIL_IP_POOL,
    MAIL_IP_POOL_MEMBER,
    MAIL_V6_LEASE,
    OUTBOX,
    DNS_ALLOC,
    MAIL_ALLOC,
    GLOBAL_ALLOC,
    GLOBAL_ROUTE,
    GLOBAL_NAME,
  ];

  /// Canonical table name for a reserved static control-plane identifier.
  #[inline]
  pub const fn name(id: TableId) -> &'static str {
    match id.get() {
      1 => "tenant",
      2 => "principal",
      3 => "credential",
      4 => "resource",
      5 => "grant",
      6 => "usage",
      7 => "trigger_rule",
      8 => "trigger_error",
      9 => "tenant_child",
      10 => "tenant_retire_task",
      11 => "principal_pg",
      12 => "usage_rollup",
      13 => "usage_pub",
      15 => "principal_member",
      16 => "dns_zone",
      17 => "dns_record",
      18 => "mail_cname_base",
      20 => "cron_job",
      21 => "cron_run",
      22 => "database_ext",
      23 => "usage_meta_delta",
      32 => "mail_domain",
      33 => "mail_domain_check",
      34 => "mail_dkim_key",
      35 => "mail_account",
      36 => "mail_route_rule",
      37 => "mail_message",
      38 => "mail_attachment",
      39 => "mail_outbox",
      40 => "mail_host_ip",
      41 => "mail_host_health",
      42 => "mail_ip_pool",
      43 => "mail_ip_pool_member",
      44 => "mail_v6_lease",
      99 => "outbox",
      248 => "dns_alloc",
      249 => "mail_alloc",
      250 => "global_alloc",
      251 => "global_route",
      252 => "global_name",
      _ => "unknown",
    }
  }

  /// Resolves a canonical control-plane table name to its reserved [`TableId`].
  pub fn from_name(table_name: &str) -> Option<TableId> {
    const NAME_LI: &[(&str, TableId)] = &[
      ("tenant", TENANT),
      ("principal", PRINCIPAL),
      ("credential", CREDENTIAL),
      ("resource", RESOURCE),
      ("grant", GRANT),
      ("usage", USAGE_DELTA),
      ("usage_delta", USAGE_DELTA),
      ("trigger_rule", TRIGGER_RULE),
      ("trigger_error", TRIGGER_ERROR),
      ("tenant_child", TENANT_CHILD),
      ("tenant_retire_task", TENANT_RETIRE_TASK),
      ("principal_pg", PRINCIPAL_PG),
      ("usage_rollup", USAGE_ROLLUP),
      ("usage_pub", USAGE_PUB),
      ("principal_member", PRINCIPAL_MEMBER),
      ("dns_zone", DNS_ZONE),
      ("dns_record", DNS_RECORD),
      ("mail_cname_base", MAIL_CNAME_BASE),
      ("cron_job", CRON_JOB),
      ("cron_run", CRON_RUN),
      ("database_ext", DATABASE_EXT),
      ("usage_meta_delta", USAGE_META_DELTA),
      ("mail_domain", MAIL_DOMAIN),
      ("mail_domain_check", MAIL_DOMAIN_CHECK),
      ("mail_dkim_key", MAIL_DKIM_KEY),
      ("mail_account", MAIL_ACCOUNT),
      ("mail_route_rule", MAIL_ROUTE_RULE),
      ("mail_message", MAIL_MESSAGE),
      ("mail_attachment", MAIL_ATTACHMENT),
      ("mail_outbox", MAIL_OUTBOX),
      ("mail_host_ip", MAIL_HOST_IP),
      ("mail_host_health", MAIL_HOST_HEALTH),
      ("mail_ip_pool", MAIL_IP_POOL),
      ("mail_ip_pool_member", MAIL_IP_POOL_MEMBER),
      ("mail_v6_lease", MAIL_V6_LEASE),
      ("outbox", OUTBOX),
      ("dns_alloc", DNS_ALLOC),
      ("mail_alloc", MAIL_ALLOC),
      ("global_alloc", GLOBAL_ALLOC),
      ("global_route", GLOBAL_ROUTE),
      ("global_name", GLOBAL_NAME),
    ];
    NAME_LI
      .iter()
      .find_map(|(name, id)| (*name == table_name).then_some(*id))
  }

  const _: () = {
    let mut i = 0;
    while i < ALL.len() {
      let id = ALL[i];
      assert!(id.get() >= 1 && id.is_static());
      if i > 0 {
        assert!(ALL[i - 1].get() < id.get());
      }
      i += 1;
    }
  };
}
