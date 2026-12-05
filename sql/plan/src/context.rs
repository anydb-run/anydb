//! Session and role state shared by every dialect binder.

use core::{fmt, marker::PhantomData};

use anydb_base::{DatabaseId, RoleId, RoleScope, TenantId};
use anydb_sql_dialect::{NamespaceModel, NullsOrder, PgDialect, SqlDialect};
use anydb_sql_ir::{NullOrder, SortDir};
use hipstr::LocalHipStr;
use smallvec::SmallVec;

/// Session facts a binder needs to resolve a name.
///
/// `D` selects the dialect default `search_path` and identifier folding. The
/// marker is zero-sized, so both the PostgreSQL AST binder and the shared
/// [`crate::IrBinder`] use one layout.
pub struct BindContext<D: SqlDialect = PgDialect> {
  /// Tenant owning the session.
  pub tenant_id: TenantId,
  /// Current database.
  pub db_id: DatabaseId,
  /// Current database name used to accept same-database qualification.
  pub current_db_name: LocalHipStr<'static>,
  /// Authenticated user name used to expand `$user`.
  pub user_name: LocalHipStr<'static>,
  /// Effective `search_path` without the implicit `pg_catalog`.
  pub search_path: SmallVec<[LocalHipStr<'static>; 4]>,
  /// Session `TimeZone` GUC used by `AT LOCAL`.
  pub time_zone: LocalHipStr<'static>,
  /// Explicit opt-in for experimental cross-database reads.
  pub allow_cross_db: bool,
  dialect: PhantomData<D>,
}

impl<D: SqlDialect> Clone for BindContext<D> {
  fn clone(&self) -> Self {
    Self {
      tenant_id: self.tenant_id,
      db_id: self.db_id,
      current_db_name: self.current_db_name.clone(),
      user_name: self.user_name.clone(),
      search_path: self.search_path.clone(),
      time_zone: self.time_zone.clone(),
      allow_cross_db: self.allow_cross_db,
      dialect: PhantomData,
    }
  }
}

impl<D: SqlDialect> fmt::Debug for BindContext<D> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("BindContext")
      .field("tenant_id", &self.tenant_id)
      .field("db_id", &self.db_id)
      .field("current_db_name", &self.current_db_name)
      .field("user_name", &self.user_name)
      .field("search_path", &self.search_path)
      .field("time_zone", &self.time_zone)
      .field("allow_cross_db", &self.allow_cross_db)
      .finish()
  }
}

impl<D: SqlDialect> PartialEq for BindContext<D> {
  fn eq(&self, other: &Self) -> bool {
    self.tenant_id == other.tenant_id
      && self.db_id == other.db_id
      && self.current_db_name == other.current_db_name
      && self.user_name == other.user_name
      && self.search_path == other.search_path
      && self.time_zone == other.time_zone
      && self.allow_cross_db == other.allow_cross_db
  }
}

impl<D: SqlDialect> Eq for BindContext<D> {}

impl<D: SqlDialect> BindContext<D> {
  /// Builds a context with the dialect default `search_path`.
  pub fn new(tenant_id: TenantId, db_id: DatabaseId, db_name: &str, user_name: &str) -> Self {
    let mut search_path = SmallVec::new();
    match D::NAMESPACE_MODEL {
      NamespaceModel::ThreeLevel => {
        search_path.push(LocalHipStr::from("$user"));
        search_path.push(LocalHipStr::from("public"));
      }
      NamespaceModel::TwoLevel => search_path.push(LocalHipStr::from("public")),
      NamespaceModel::UserAsSchema => search_path.push(LocalHipStr::from("$user")),
    }
    Self {
      tenant_id,
      db_id,
      current_db_name: LocalHipStr::from(db_name),
      user_name: LocalHipStr::from(user_name),
      search_path,
      time_zone: LocalHipStr::from("UTC"),
      allow_cross_db: false,
      dialect: PhantomData,
    }
  }

  /// Replaces the effective `search_path`.
  pub fn with_search_path(mut self, search_path: &[&str]) -> Self {
    let mut path = SmallVec::new();
    for name in search_path {
      path.push(LocalHipStr::from(*name));
    }
    self.search_path = path;
    self
  }

  /// Sets the session `TimeZone` used by `AT LOCAL`.
  #[must_use]
  pub fn with_time_zone(mut self, time_zone: &str) -> Self {
    self.time_zone = LocalHipStr::from(time_zone);
    self
  }

  /// Enables or disables experimental cross-database reads.
  pub const fn with_cross_db(mut self, allow: bool) -> Self {
    self.allow_cross_db = allow;
    self
  }
}

/// Role attributes that decide whether row security applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RoleContext {
  /// Authenticated role.
  pub role_id: RoleId,
  /// Superusers always bypass row security.
  pub is_superuser: bool,
  /// Roles carrying `BYPASSRLS` bypass row security.
  pub bypass_rls: bool,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
}

impl RoleContext {
  /// Ordinary role without bypass privileges.
  pub const fn role(role_id: RoleId) -> Self {
    Self {
      role_id,
      is_superuser: false,
      bypass_rls: false,
      scope: RoleScope::DatabaseScoped,
    }
  }

  /// Superuser context.
  pub const fn superuser(role_id: RoleId) -> Self {
    Self {
      role_id,
      is_superuser: true,
      bypass_rls: false,
      scope: RoleScope::ClusterSuperuser,
    }
  }

  /// Replaces the administrative breadth.
  #[inline]
  pub const fn with_scope(mut self, scope: RoleScope) -> Self {
    self.scope = scope;
    self
  }

  /// Whether row security is enforced for this role.
  #[inline]
  pub const fn enforces_rls(self) -> bool {
    !self.is_superuser && !self.bypass_rls
  }
}

/// Resolves a possibly default sort direction and null placement for `D`.
#[inline]
pub const fn resolve_null_order<D: SqlDialect>(dir: SortDir, nulls: NullOrder) -> NullOrder {
  if !matches!(nulls, NullOrder::Default) {
    return nulls;
  }
  let order = match dir {
    SortDir::Desc => D::DESC_DEFAULT_NULLS,
    SortDir::Default | SortDir::Asc => D::ASC_DEFAULT_NULLS,
  };
  match order {
    NullsOrder::First => NullOrder::First,
    NullsOrder::Last => NullOrder::Last,
  }
}
