//! Streaming control-plane table and transactional event emission contracts.

use core::{error::Error as CoreError, fmt, future::Future, result::Result as CoreResult};

use anydb_spi_type::{EngineId, TenantId};

use crate::{Error, EventInput, TriggerCtx};

/// Maximum rows returned by one bounded scan page.
pub const DEFAULT_SCAN_LIMIT: usize = 256;

/// Result alias for control-plane table operations.
pub type TableResult<T> = CoreResult<T, TableError>;

/// Typed table error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableError {
  /// Contract-level validation error.
  Contract(Error),
  /// Underlying KV or table backend failure.
  Backend(String),
  /// Requested table is not registered.
  TableNotFound,
  /// Cursor could not advance.
  Cursor(String),
}

impl fmt::Display for TableError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Contract(err) => fmt::Display::fmt(err, f),
      Self::Backend(reason) => write!(f, "control table backend error: {reason}"),
      Self::TableNotFound => f.write_str("control table not found"),
      Self::Cursor(reason) => write!(f, "control table cursor error: {reason}"),
    }
  }
}

impl CoreError for TableError {}

impl From<Error> for TableError {
  fn from(value: Error) -> Self {
    Self::Contract(value)
  }
}

/// Open control-plane table identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct SysTableId(u16);

impl SysTableId {
  /// Tenant metadata table.
  pub const TENANT: Self = Self(1);
  /// Principal table.
  pub const PRINCIPAL: Self = Self(2);
  /// Credential binding table.
  pub const CREDENTIAL: Self = Self(3);
  /// Resource directory table.
  pub const RESOURCE: Self = Self(4);
  /// Grant table.
  pub const GRANT: Self = Self(5);
  /// Usage table.
  pub const USAGE: Self = Self(6);
  /// Trigger rule table.
  pub const TRIGGER_RULE: Self = Self(7);
  /// Trigger error table.
  pub const TRIGGER_ERROR: Self = Self(8);
  /// Authoritative DNS zone table.
  pub const DNS_ZONE: Self = Self(16);
  /// Authoritative DNS record table.
  pub const DNS_RECORD: Self = Self(17);
  /// Root and tenant CNAME base domain table.
  pub const MAIL_CNAME_BASE: Self = Self(18);
  /// Mail domain configuration table.
  pub const MAIL_DOMAIN: Self = Self(32);
  /// Mail domain verification state table.
  pub const MAIL_DOMAIN_CHECK: Self = Self(33);
  /// Mail DKIM key slot table.
  pub const MAIL_DKIM_KEY: Self = Self(34);
  /// Mail account table.
  pub const MAIL_ACCOUNT: Self = Self(35);
  /// Mail route rule table.
  pub const MAIL_ROUTE_RULE: Self = Self(36);
  /// Mail message table.
  pub const MAIL_MESSAGE: Self = Self(37);
  /// Mail attachment table.
  pub const MAIL_ATTACHMENT: Self = Self(38);
  /// Mail outbox table.
  pub const MAIL_OUTBOX: Self = Self(39);
  /// Mail host IP report table.
  pub const MAIL_HOST_IP: Self = Self(40);
  /// Mail host health table.
  pub const MAIL_HOST_HEALTH: Self = Self(41);
  /// Mail IP pool table.
  pub const MAIL_IP_POOL: Self = Self(42);
  /// Mail IP pool member table.
  pub const MAIL_IP_POOL_MEMBER: Self = Self(43);
  /// Mail IPv6 lease table.
  pub const MAIL_V6_LEASE: Self = Self(44);

  /// Wraps a raw table id.
  #[inline]
  pub const fn new(raw: u16) -> Self {
    Self(raw)
  }

  /// Returns the raw table id.
  #[inline]
  pub const fn get(self) -> u16 {
    self.0
  }

  /// Canonical PostgreSQL projection table name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self.0 {
      1 => "tenant",
      2 => "principal",
      3 => "credential",
      4 => "resource",
      5 => "grant",
      6 => "usage",
      7 => "trigger_rule",
      8 => "trigger_error",
      16 => "dns_zone",
      17 => "dns_record",
      18 => "mail_cname_base",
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
      _ => "unknown",
    }
  }

  /// Resolves a canonical table name.
  pub fn from_name(name: &str) -> Option<Self> {
    const NAME_LI: &[(&str, SysTableId)] = &[
      ("tenant", SysTableId::TENANT),
      ("principal", SysTableId::PRINCIPAL),
      ("credential", SysTableId::CREDENTIAL),
      ("resource", SysTableId::RESOURCE),
      ("grant", SysTableId::GRANT),
      ("usage", SysTableId::USAGE),
      ("trigger_rule", SysTableId::TRIGGER_RULE),
      ("trigger_error", SysTableId::TRIGGER_ERROR),
      ("dns_zone", SysTableId::DNS_ZONE),
      ("dns_record", SysTableId::DNS_RECORD),
      ("mail_cname_base", SysTableId::MAIL_CNAME_BASE),
      ("mail_domain", SysTableId::MAIL_DOMAIN),
      ("mail_domain_check", SysTableId::MAIL_DOMAIN_CHECK),
      ("mail_dkim_key", SysTableId::MAIL_DKIM_KEY),
      ("mail_account", SysTableId::MAIL_ACCOUNT),
      ("mail_route_rule", SysTableId::MAIL_ROUTE_RULE),
      ("mail_message", SysTableId::MAIL_MESSAGE),
      ("mail_attachment", SysTableId::MAIL_ATTACHMENT),
      ("mail_outbox", SysTableId::MAIL_OUTBOX),
      ("mail_host_ip", SysTableId::MAIL_HOST_IP),
      ("mail_host_health", SysTableId::MAIL_HOST_HEALTH),
      ("mail_ip_pool", SysTableId::MAIL_IP_POOL),
      ("mail_ip_pool_member", SysTableId::MAIL_IP_POOL_MEMBER),
      ("mail_v6_lease", SysTableId::MAIL_V6_LEASE),
    ];
    NAME_LI
      .iter()
      .find_map(|(table_name, id)| (*table_name == name).then_some(*id))
  }
}

/// Comparison operator of a column push-down predicate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SysPredOp {
  /// Exact byte equality.
  Eq,
  /// Byte prefix match.
  Prefix,
  /// Lexicographical greater or equal.
  Gte,
  /// Lexicographical less or equal.
  Lte,
  /// Negated exact byte equality.
  Ne,
}

/// One column predicate pushed down to the scan cursor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysPredicate {
  /// Zero-based logical column ordinal.
  pub column: u16,
  /// Comparison operator.
  pub op: SysPredOp,
  /// Encoded comparison value.
  pub value: Vec<u8>,
}

/// Bounded streaming scan request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysScanReq {
  /// Target control-plane table.
  pub table: SysTableId,
  /// Caller tenant used for subtree scoping.
  pub tenant_id: TenantId,
  /// Whether descendants of `tenant_id` are included.
  pub include_subtree: bool,
  /// Exclusive lower key bound.
  pub start: Option<Vec<u8>>,
  /// Optional inclusive upper key bound.
  pub end: Option<Vec<u8>>,
  /// Maximum rows returned by the scan.
  pub limit: usize,
  /// Column predicates pushed down to the backend.
  pub predicate_li: Vec<SysPredicate>,
}

impl SysScanReq {
  /// Creates a tenant-scoped scan request with the default page limit.
  #[inline]
  pub fn new(table: SysTableId, tenant_id: TenantId) -> Self {
    Self {
      table,
      tenant_id,
      include_subtree: false,
      start: None,
      end: None,
      limit: DEFAULT_SCAN_LIMIT,
      predicate_li: Vec::new(),
    }
  }
}

/// Encoded control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysRow {
  /// Encoded primary key bytes.
  pub key: Vec<u8>,
  /// Versioned value bytes.
  pub value: Vec<u8>,
}

/// Constant-memory row cursor.
pub trait SysRowCursor {
  /// Returns the next row, or `None` after exhaustion.
  fn next(&mut self) -> impl Future<Output = TableResult<Option<SysRow>>>;
}

/// One staged mutation of a control-plane row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SysMutation {
  /// Inserts or replaces one row.
  Put {
    /// Primary key bytes.
    key: Vec<u8>,
    /// Versioned value bytes.
    value: Vec<u8>,
  },
  /// Deletes one row.
  Delete {
    /// Primary key bytes.
    key: Vec<u8>,
  },
}

/// Atomic control-plane mutation batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SysMutateReq {
  /// Target control-plane table.
  pub table: SysTableId,
  /// Tenant shard owning the mutation.
  pub tenant_id: TenantId,
  /// Ordered mutation list applied in one transaction.
  pub mutation_li: Vec<SysMutation>,
}

/// Mutation receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SysMutateRes {
  /// Number of mutations applied.
  pub applied: usize,
  /// Commit timestamp assigned by the backend.
  pub commit_ts: u64,
}

/// Per-core streaming control-plane table contract.
pub trait SysTableSpi {
  /// Cursor type returned by [`Self::scan_stream`].
  type Cursor: SysRowCursor;

  /// Starts a bounded streaming scan.
  fn scan_stream(&self, req: SysScanReq) -> impl Future<Output = TableResult<Self::Cursor>>;

  /// Applies an atomic control-plane mutation batch.
  fn mutate(&self, req: SysMutateReq) -> impl Future<Output = TableResult<SysMutateRes>>;
}

/// Synchronous transaction-local row sink used by [`EventEmitSpi::stage_in_txn`].
pub trait EventTxnSink {
  /// Stages a row write inside the caller transaction.
  fn put(&mut self, key: Vec<u8>, value: Vec<u8>);

  /// Stages a row delete inside the caller transaction.
  fn delete(&mut self, key: Vec<u8>);
}

/// One event submitted for transactional rule matching.
#[derive(Debug, Clone, Copy)]
pub struct EventStageReq<'a> {
  /// Tenant that produced the event.
  pub origin_tenant_id: TenantId,
  /// Commit timestamp of the enclosing transaction.
  pub commit_ts: u64,
  /// Event content.
  pub input: &'a EventInput,
}

/// Cross-engine transactional event emission contract.
pub trait EventEmitSpi {
  /// Backend error type.
  type Err;

  /// Zero-allocation fast path deciding whether any rule matches.
  fn has_rules(&self, tenant_id: TenantId, engine_id: EngineId, is_sys: bool) -> bool;

  /// Stages matched trigger envelopes into the caller transaction.
  ///
  /// Returns the number of envelopes staged.
  fn stage_in_txn<S: EventTxnSink>(
    &self,
    sink: &mut S,
    ctx: &TriggerCtx,
    req: &EventStageReq<'_>,
  ) -> CoreResult<usize, Self::Err>;
}
