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
  /// Mail lazy rollover daily quota counter table.
  pub const MAIL_DAILY_QUOTA: TableId = TableId::new(45);
  /// Mail recipient suppression table.
  pub const MAIL_SUPPRESSION: TableId = TableId::new(46);
  /// Mail verified forward destination table.
  pub const MAIL_FORWARD_DEST: TableId = TableId::new(53);
  /// Mail quota group policy table.
  pub const MAIL_QUOTA_GROUP: TableId = TableId::new(54);
  /// Mail quota group membership table.
  pub const MAIL_QUOTA_GROUP_MEMBER: TableId = TableId::new(55);
  /// Unified cross-protocol TLS certificate store table.
  pub const TLS_CERT_STORE: TableId = TableId::new(56);
  /// Mail 16-bucket distributed DNS verification schedule queue.
  pub const MAIL_VERIFY_QUEUE: TableId = TableId::new(57);
  /// Mail forwarding verification/opt-out token index table.
  pub const MAIL_FORWARD_TOKEN_IDX: TableId = TableId::new(58);
  /// Per-tenant hourly manual DNS verification quota table.
  pub const MAIL_VERIFY_TENANT_QUOTA: TableId = TableId::new(59);
  /// Encrypted tenant worker secret store table.
  pub const WORKER_SECRET: TableId = TableId::new(60);
  /// Valkey key-prefix grants.
  pub const VALKEY_ACL: TableId = TableId::new(61);
  /// Valkey upstream configuration.
  pub const VALKEY_REPLICA: TableId = TableId::new(62);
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
    MAIL_DAILY_QUOTA,
    MAIL_SUPPRESSION,
    MAIL_FORWARD_DEST,
    MAIL_QUOTA_GROUP,
    MAIL_QUOTA_GROUP_MEMBER,
    TLS_CERT_STORE,
    MAIL_VERIFY_QUEUE,
    MAIL_FORWARD_TOKEN_IDX,
    MAIL_VERIFY_TENANT_QUOTA,
    WORKER_SECRET,
    VALKEY_ACL,
    VALKEY_REPLICA,
    OUTBOX,
    DNS_ALLOC,
    MAIL_ALLOC,
    GLOBAL_ALLOC,
    GLOBAL_ROUTE,
    GLOBAL_NAME,
  ];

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
