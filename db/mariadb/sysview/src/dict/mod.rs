//! On-demand rendering of the MariaDB virtual dictionaries.
//!
//! One shared snapshot describes every tenant. A render clamps rows to the
//! caller's `(tenant_id, user, host, privileges)` and returns them without
//! storing a per-tenant copy of the catalog.

mod info;
mod mysql;

use anydb_base::{DatabaseId, PrivFlag, RoleId, TenantId};
use anydb_catalog::{DatabaseMeta, TableMeta};
use anydb_usage::UsageCounter;

use crate::{
  Error, Result, host_match,
  relation::{INFORMATION_SCHEMA, MYSQL_SCHEMA, PERFORMANCE_SCHEMA, VirtualRelation, relation},
};

/// One value of a synthesized row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictValue {
  /// SQL `NULL`.
  Null,
  /// Character value.
  Text(String),
  /// Signed integer value.
  Int(i64),
  /// Unsigned integer value.
  Uint(u64),
  /// Boolean value.
  Bool(bool),
}

/// One row of a synthesized relation.
pub type DictRow = Vec<DictValue>;

/// One database visible to the renderer.
#[derive(Debug, Clone, Copy)]
pub struct DictDatabase<'a> {
  /// Tenant owning the database.
  pub tenant_id: TenantId,
  /// Database descriptor.
  pub meta: &'a DatabaseMeta,
}

impl<'a> DictDatabase<'a> {
  /// Builds one database binding.
  #[must_use]
  pub const fn new(tenant_id: TenantId, meta: &'a DatabaseMeta) -> Self {
    Self { tenant_id, meta }
  }
}

/// One account of the caller's tenant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictUser {
  /// Tenant owning the account.
  pub tenant_id: TenantId,
  /// Account name.
  pub name: String,
  /// Account host pattern.
  pub host: String,
  /// Role identifier.
  pub role_id: RoleId,
  /// Authentication plugin.
  pub plugin: String,
  /// Stored authentication string.
  pub authentication: String,
  /// Global privileges.
  pub global_priv: PrivFlag,
  /// Whether the account may grant its privileges.
  pub grant_option: bool,
  /// Whether the account is locked.
  pub locked: bool,
}

/// Object scope of one stored grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DictScope {
  /// Every database of the tenant.
  Global,
  /// One database.
  Database(String),
  /// One table inside a database.
  Table(String, String),
}

/// One stored privilege grant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictGrant {
  /// Tenant owning the grant.
  pub tenant_id: TenantId,
  /// Grantee name.
  pub user: String,
  /// Grantee host pattern.
  pub host: String,
  /// Object scope.
  pub scope: DictScope,
  /// Granted privileges.
  pub priv_flag: PrivFlag,
  /// Whether the grantee may grant the privileges onward.
  pub grant_option: bool,
}

/// One billing usage row exposed by the `ANYDB_*_USAGE` views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictUsage {
  /// Tenant owning the counters.
  pub tenant_id: TenantId,
  /// Database owning the counters.
  pub db_id: DatabaseId,
  /// Database name.
  pub db_name: String,
  /// Engine name.
  pub engine: String,
  /// Window start in Unix milliseconds.
  pub window_start_ms: u64,
  /// Accumulated counters of the window.
  pub counter: UsageCounter,
}

/// One session variable rendered by `performance_schema`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DictVar {
  /// Variable name.
  pub name: String,
  /// Rendered value.
  pub value: String,
}

/// Authenticated caller of one virtual scan.
#[derive(Debug, Clone)]
pub struct DictSession<'a> {
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Current database identifier.
  pub db_id: DatabaseId,
  /// Current database name.
  pub db_name: &'a str,
  /// Authenticated account name.
  pub user: &'a str,
  /// Peer host.
  pub host: &'a str,
  /// Authenticated role.
  pub role_id: RoleId,
  /// Implicit privileges of the account on its own database.
  pub priv_flag: PrivFlag,
  /// Whether the caller may inspect every database of the tenant.
  pub is_admin: bool,
  /// Connection identifier.
  pub connection_id: u64,
  /// Session variables.
  pub var_li: &'a [DictVar],
}

impl DictSession<'_> {
  /// Account spelling used by privilege views.
  #[must_use]
  pub fn grantee(&self) -> String {
    format!("'{}'@'{}'", self.user, self.host)
  }
}

/// One shared catalog snapshot backing every virtual scan.
#[derive(Debug, Clone, Copy, Default)]
pub struct DictCatalog<'a> {
  /// Databases of every tenant served by this listener.
  pub database_li: &'a [DictDatabase<'a>],
  /// Tables of every database.
  pub table_li: &'a [&'a TableMeta],
  /// Accounts of every tenant.
  pub user_li: &'a [DictUser],
  /// Privilege grants of every tenant.
  pub grant_li: &'a [DictGrant],
  /// Billing counters.
  pub usage_li: &'a [DictUsage],
}

impl<'a> DictCatalog<'a> {
  /// Binds one shared snapshot.
  #[must_use]
  pub const fn new(
    database_li: &'a [DictDatabase<'a>],
    table_li: &'a [&'a TableMeta],
    user_li: &'a [DictUser],
    grant_li: &'a [DictGrant],
    usage_li: &'a [DictUsage],
  ) -> Self {
    Self {
      database_li,
      table_li,
      user_li,
      grant_li,
      usage_li,
    }
  }

  /// Renders one relation for the authenticated caller.
  ///
  /// # Errors
  ///
  /// Returns [`Error::UnknownView`] when the schema or relation is unknown.
  pub fn row_li(
    &self,
    schema: &str,
    name: &str,
    session: &DictSession<'_>,
  ) -> Result<Vec<DictRow>> {
    let view = relation(schema, name).ok_or_else(|| Error::UnknownView(name.to_owned()))?;
    Ok(self.render(view, session))
  }

  /// Renders one resolved relation.
  pub(crate) fn render(
    &self,
    view: &'static VirtualRelation,
    session: &DictSession<'_>,
  ) -> Vec<DictRow> {
    match view.schema {
      INFORMATION_SCHEMA => info::render(self, view.name, session),
      MYSQL_SCHEMA => mysql::render_mysql(self, view.name, session),
      PERFORMANCE_SCHEMA => mysql::render_performance(self, view.name, session),
      _ => Vec::new(),
    }
  }

  /// Looks up one database name inside the caller's tenant.
  pub(crate) fn database_name(&self, tenant_id: TenantId, db_id: DatabaseId) -> &str {
    self
      .database_li
      .iter()
      .find(|database| database.tenant_id == tenant_id && database.meta.db_id == db_id)
      .map_or("", |database| database.meta.name.as_str())
  }

  /// Whether one database is visible to the caller.
  pub(crate) fn db_visible(&self, db_id: DatabaseId, session: &DictSession<'_>) -> bool {
    session.is_admin || db_id == session.db_id
  }

  /// Whether one table is visible to the caller.
  pub(crate) fn table_visible(&self, table: &TableMeta, session: &DictSession<'_>) -> bool {
    table.tenant_id == session.tenant_id && self.db_visible(table.db_id, session)
  }

  /// Visible databases of the caller's tenant.
  pub(crate) fn database_iter(
    &self,
    session: &DictSession<'_>,
  ) -> impl Iterator<Item = &DatabaseMeta> {
    self
      .database_li
      .iter()
      .filter(|database| database.tenant_id == session.tenant_id)
      .filter(|database| self.db_visible(database.meta.db_id, session))
      .map(|database| database.meta)
  }

  /// Visible tables of the caller's tenant.
  pub(crate) fn table_iter(&self, session: &DictSession<'_>) -> impl Iterator<Item = &TableMeta> {
    self
      .table_li
      .iter()
      .copied()
      .filter(|table| self.table_visible(table, session))
  }

  /// Whether one account is visible to the caller.
  ///
  /// A non-administrative caller sees its own account regardless of the host
  /// spelling the account was created with: `'user'@'%'` and a CIDR pattern
  /// both match the real peer address, mirroring login resolution.
  pub(crate) fn user_visible(&self, user: &DictUser, session: &DictSession<'_>) -> bool {
    user.tenant_id == session.tenant_id
      && (session.is_admin
        || (user.name == session.user && host_match(&user.host, session.host)))
  }

  /// Visible grants of the caller's tenant.
  pub(crate) fn grant_iter(&self, session: &DictSession<'_>) -> impl Iterator<Item = &DictGrant> {
    self.grant_li.iter().filter(move |grant| {
      grant.tenant_id == session.tenant_id
        && (session.is_admin
          || (grant.user == session.user && host_match(&grant.host, session.host)))
    })
  }
}

/// Builds one text value.
pub(crate) fn text(value: &str) -> DictValue {
  DictValue::Text(value.to_owned())
}

/// Builds one nullable text value.
pub(crate) fn text_opt(value: Option<&str>) -> DictValue {
  value.map_or(DictValue::Null, text)
}

/// Numeric privilege names set in `flag`.
pub fn priv_name_li(flag: PrivFlag) -> Vec<&'static str> {
  const NAME_LI: [(PrivFlag, &str); 11] = [
    (PrivFlag::SELECT, "SELECT"),
    (PrivFlag::INSERT, "INSERT"),
    (PrivFlag::UPDATE, "UPDATE"),
    (PrivFlag::DELETE, "DELETE"),
    (PrivFlag::CREATE, "CREATE"),
    (PrivFlag::TRUNCATE, "TRUNCATE"),
    (PrivFlag::REFERENCES, "REFERENCES"),
    (PrivFlag::TRIGGER, "TRIGGER"),
    (PrivFlag::CONNECT, "CONNECT"),
    (PrivFlag::USAGE, "USAGE"),
    (PrivFlag::MAINTAIN, "MAINTAIN"),
  ];
  let mut out = Vec::new();
  for (bit, name) in NAME_LI {
    if flag.contains(bit) && !(bit == PrivFlag::USAGE && !flag.is_empty()) {
      out.push(name);
    }
  }
  if out.is_empty() {
    out.push("USAGE");
  }
  out
}
