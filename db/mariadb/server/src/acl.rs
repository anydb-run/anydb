//! Tenant-scoped account and privilege store.
//!
//! Every listener keeps one in-memory ACL snapshot per served tenant. Accounts
//! are keyed by `(tenant_id, user, host)`, so a name created by one tenant is
//! never visible to another. The virtual `mysql.*` and
//! `information_schema.*_PRIVILEGES` views render this snapshot on demand.

use core::cell::RefCell;

use anydb_base::{PrivFlag, RoleId, RoleScope, TenantId};
use anydb_engine_spi::SessionIdentity;
use anydb_mariadb_sysview::{DictGrant, DictScope, DictUser, priv_name_li};
use ihash::HashMap;

use crate::{engine::SqlErr, host::host_match};

/// One stored account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclAccount {
  /// Tenant owning the account.
  pub tenant_id: TenantId,
  /// Account name.
  pub name: String,
  /// Account host pattern.
  pub host: String,
  /// Authenticated role.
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

impl AclAccount {
  /// Builds one dictionary user row from this account.
  #[must_use]
  pub fn dict_user(&self) -> DictUser {
    DictUser {
      tenant_id: self.tenant_id,
      name: self.name.clone(),
      host: self.host.clone(),
      role_id: self.role_id,
      plugin: self.plugin.clone(),
      authentication: self.authentication.clone(),
      global_priv: self.global_priv,
      grant_option: self.grant_option,
      locked: self.locked,
    }
  }
}

/// One database or table target of a privilege check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PrivTarget<'a> {
  /// Database name.
  pub db_name: &'a str,
  /// Table name, or `None` for a database-level check.
  pub table_name: Option<&'a str>,
}

/// One privilege grant request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantReq {
  /// Object scope.
  pub scope: DictScope,
  /// Granted privileges.
  pub priv_flag: PrivFlag,
  /// Whether the grantee may grant the privileges onward.
  pub grant_option: bool,
}

/// Accounts and privilege grants of every tenant served by one listener.
#[derive(Debug, Default)]
pub struct AclStore {
  account_li: Vec<AclAccount>,
  grant_li: Vec<DictGrant>,
  index: RefCell<AclIndex>,
}

/// Per-tenant row indexes over the flat account and grant vectors.
///
/// Writes invalidate the index and the next read rebuilds it in one pass, so a
/// tenant's login and privilege checks only visit its own rows.
#[derive(Debug, Default)]
struct AclIndex {
  /// Account row indexes keyed by raw tenant id.
  account: HashMap<u64, Vec<usize>>,
  /// Grant row indexes keyed by raw tenant id.
  grant: HashMap<u64, Vec<usize>>,
  /// Whether the vectors changed since the last rebuild.
  dirty: bool,
}

impl AclStore {
  /// Creates an empty store.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Marks the tenant index stale after a row change.
  fn mark_dirty(&self) {
    self.index.borrow_mut().dirty = true;
  }

  /// Rebuilds the per-tenant row index when a write invalidated it.
  fn ensure_index(&self) {
    let mut index = self.index.borrow_mut();
    if !index.dirty {
      return;
    }
    index.account.clear();
    index.grant.clear();
    for (pos, account) in self.account_li.iter().enumerate() {
      index
        .account
        .entry(account.tenant_id.get())
        .or_default()
        .push(pos);
    }
    for (pos, grant) in self.grant_li.iter().enumerate() {
      index
        .grant
        .entry(grant.tenant_id.get())
        .or_default()
        .push(pos);
    }
    index.dirty = false;
  }

  /// Whether one tenant already has a matching account row.
  fn account_matches(&self, tenant_id: TenantId, name: &str, host: &str) -> bool {
    self.ensure_index();
    let index = self.index.borrow();
    let Some(rows) = index.account.get(&tenant_id.get()) else {
      return false;
    };
    rows.iter().any(|&pos| {
      let account = &self.account_li[pos];
      account.name == name && host_match(&account.host, host)
    })
  }

  /// Whether one tenant already has an account with the exact host spelling.
  fn account_host_exists(&self, tenant_id: TenantId, name: &str, host: &str) -> bool {
    self.ensure_index();
    let index = self.index.borrow();
    let Some(rows) = index.account.get(&tenant_id.get()) else {
      return false;
    };
    rows.iter().any(|&pos| {
      let account = &self.account_li[pos];
      account.name == name && account.host.eq_ignore_ascii_case(host)
    })
  }

  /// Host spelling of the first grant of one tenant that admits `host`.
  fn grant_host_for(&self, tenant_id: TenantId, name: &str, host: &str) -> Option<String> {
    self.ensure_index();
    let index = self.index.borrow();
    let rows = index.grant.get(&tenant_id.get())?;
    rows.iter().find_map(|&pos| {
      let grant = &self.grant_li[pos];
      (grant.user == name && host_match(&grant.host, host)).then(|| grant.host.clone())
    })
  }

  /// Installs the login account of one authenticated session.
  ///
  /// An account already registered for this name and peer host is left
  /// untouched, so an explicit `CREATE USER` plus a least-privilege `GRANT`
  /// never gains an implicit `ALL`. A matching grant registers a
  /// privilege-free account under the grant's host spelling, mirroring
  /// MariaDB's implicit account creation. Only a login with neither an account
  /// nor a grant is auto-registered with implicit privileges: a
  /// database-scoped role receives `ALL` on its own database only, and an
  /// administrative role receives global `ALL`.
  pub fn ensure_login(&mut self, identity: &SessionIdentity, host: &str) {
    let tenant_id = identity.tenant_id;
    let name = identity.role_name.as_str();
    if self.account_matches(tenant_id, name, host) {
      return;
    }
    // A `GRANT ... TO 'user'@'host'` without a preceding `CREATE USER` still
    // defines the account; MariaDB creates the account implicitly. Register a
    // privilege-free row under the grant's host spelling so `mysql.user` and
    // `SHOW GRANTS FOR` see it, but add no implicit grant.
    if let Some(grant_host) = self.grant_host_for(tenant_id, name, host) {
      if !self.account_host_exists(tenant_id, name, &grant_host) {
        self.account_li.push(AclAccount {
          tenant_id,
          name: name.to_owned(),
          host: grant_host,
          role_id: identity.role_id,
          plugin: String::from("mysql_native_password"),
          authentication: String::new(),
          global_priv: PrivFlag::NONE,
          grant_option: false,
          locked: false,
        });
        self.mark_dirty();
      }
      return;
    }
    let admin = is_admin(identity);
    self.account_li.push(AclAccount {
      tenant_id,
      name: name.to_owned(),
      host: host.to_owned(),
      role_id: identity.role_id,
      plugin: String::from("mysql_native_password"),
      authentication: String::new(),
      global_priv: if admin { PrivFlag::ALL } else { PrivFlag::NONE },
      grant_option: admin,
      locked: false,
    });
    self.mark_dirty();
    if admin {
      self.grant(
        tenant_id,
        name,
        host,
        GrantReq {
          scope: DictScope::Global,
          priv_flag: PrivFlag::ALL,
          grant_option: true,
        },
      );
    } else if !identity.db_name.is_empty() {
      self.grant(
        tenant_id,
        name,
        host,
        GrantReq {
          scope: DictScope::Database(identity.db_name.as_str().to_owned()),
          priv_flag: PrivFlag::ALL,
          grant_option: false,
        },
      );
    }
  }

  /// Creates one account.
  ///
  /// # Errors
  ///
  /// Returns `1396` when the account exists and `IF NOT EXISTS` is unset.
  pub fn create_user(
    &mut self,
    tenant_id: TenantId,
    name: &str,
    host: &str,
    password: Option<&str>,
    if_not_exists: bool,
  ) -> Result<(), SqlErr> {
    if self.find(tenant_id, name, host).is_some() {
      if if_not_exists {
        return Ok(());
      }
      return Err(SqlErr::new(
        1396,
        "HY000",
        format!("Operation CREATE USER failed for '{name}'@'{host}'"),
      ));
    }
    self.account_li.push(AclAccount {
      tenant_id,
      name: name.to_owned(),
      host: host.to_owned(),
      role_id: RoleId::default(),
      plugin: String::from("mysql_native_password"),
      authentication: password.unwrap_or_default().to_owned(),
      global_priv: PrivFlag::NONE,
      grant_option: false,
      locked: false,
    });
    self.mark_dirty();
    Ok(())
  }

  /// Alters the password of one account.
  ///
  /// # Errors
  ///
  /// Returns `1396` when the account does not exist.
  pub fn alter_user(
    &mut self,
    tenant_id: TenantId,
    name: &str,
    host: &str,
    password: Option<&str>,
  ) -> Result<(), SqlErr> {
    let Some(account) = self.find_mut(tenant_id, name, host) else {
      return Err(operation_err("ALTER USER", name, host));
    };
    if let Some(password) = password {
      account.authentication = password.to_owned();
    }
    Ok(())
  }

  /// Drops one account and every grant it holds.
  ///
  /// # Errors
  ///
  /// Returns `1396` when the account is missing and `IF EXISTS` is unset.
  pub fn drop_user(
    &mut self,
    tenant_id: TenantId,
    name: &str,
    host: &str,
    if_exists: bool,
  ) -> Result<(), SqlErr> {
    let before = self.account_li.len();
    self.account_li.retain(|account| {
      !(account.tenant_id == tenant_id && account.name == name && account.host == host)
    });
    if self.account_li.len() == before {
      if if_exists {
        return Ok(());
      }
      return Err(operation_err("DROP USER", name, host));
    }
    self
      .grant_li
      .retain(|grant| !(grant.tenant_id == tenant_id && grant.user == name && grant.host == host));
    self.mark_dirty();
    Ok(())
  }

  /// Adds one privilege grant.
  pub fn grant(&mut self, tenant_id: TenantId, name: &str, host: &str, req: GrantReq) {
    let mut merged = false;
    if let Some(grant) = self.grant_li.iter_mut().find(|grant| {
      grant.tenant_id == tenant_id
        && grant.user == name
        && grant.host == host
        && grant.scope == req.scope
    }) {
      grant.priv_flag |= req.priv_flag;
      grant.grant_option |= req.grant_option;
      merged = true;
    }
    if merged {
      self.mark_dirty();
      return;
    }
    self.grant_li.push(DictGrant {
      tenant_id,
      user: name.to_owned(),
      host: host.to_owned(),
      scope: req.scope,
      priv_flag: req.priv_flag,
      grant_option: req.grant_option,
    });
    self.mark_dirty();
  }

  /// Removes privileges from one grant.
  pub fn revoke(
    &mut self,
    tenant_id: TenantId,
    name: &str,
    host: &str,
    scope: &DictScope,
    priv_flag: PrivFlag,
  ) {
    let mut drop_row = false;
    for grant in &mut self.grant_li {
      if grant.tenant_id != tenant_id
        || grant.user != name
        || grant.host != host
        || &grant.scope != scope
      {
        continue;
      }
      grant.priv_flag &= !priv_flag;
      drop_row = grant.priv_flag.is_empty();
    }
    if drop_row {
      self.grant_li.retain(|grant| {
        !(grant.tenant_id == tenant_id
          && grant.user == name
          && grant.host == host
          && &grant.scope == scope)
      });
      self.mark_dirty();
    }
  }

  /// Whether `(tenant, user, host)` holds every privilege in `need` on
  /// `db_name`, or on `table_name` inside it.
  ///
  /// The host half of every grant is matched as a pattern, so a grant stored
  /// for `'user'@'%'` or a CIDR range governs the real peer address. A
  /// table-scoped grant covers only its own table for a concrete target; it
  /// also makes its database visible when `need` is empty, which is what
  /// `SHOW` uses to decide whether a schema may be inspected at all.
  #[must_use]
  pub fn has_priv(
    &self,
    tenant_id: TenantId,
    name: &str,
    host: &str,
    target: PrivTarget<'_>,
    need: PrivFlag,
  ) -> bool {
    self.ensure_index();
    let index = self.index.borrow();
    let Some(rows) = index.grant.get(&tenant_id.get()) else {
      return false;
    };
    rows.iter().any(|&pos| {
      let grant = &self.grant_li[pos];
      grant.user == name
        && host_match(&grant.host, host)
        && grant.priv_flag.contains(need)
        && match &grant.scope {
          DictScope::Global => true,
          DictScope::Database(db) => db.eq_ignore_ascii_case(target.db_name),
          DictScope::Table(db, table) => {
            db.eq_ignore_ascii_case(target.db_name)
              && match target.table_name {
                Some(table_name) => table.eq_ignore_ascii_case(table_name),
                None => need.is_empty(),
              }
          }
        }
    })
  }

  /// Stored host pattern of the account or grant selected for `host`.
  ///
  /// The exact spelling is tried first so `SHOW GRANTS FOR 'user'@'host'`
  /// keeps its identifier semantics; a wildcard or CIDR record then matches
  /// the real peer address of the caller.
  #[must_use]
  pub fn matched_host(&self, tenant_id: TenantId, name: &str, host: &str) -> Option<String> {
    self.ensure_index();
    {
      let index = self.index.borrow();
      if let Some(rows) = index.account.get(&tenant_id.get()) {
        if let Some(host) = rows.iter().find_map(|&pos| {
          let account = &self.account_li[pos];
          (account.name == name && account.host == host).then(|| account.host.clone())
        }) {
          return Some(host);
        }
        if let Some(host) = rows.iter().find_map(|&pos| {
          let account = &self.account_li[pos];
          (account.name == name && host_match(&account.host, host)).then(|| account.host.clone())
        }) {
          return Some(host);
        }
      }
    }
    self.grant_host_for(tenant_id, name, host)
  }

  /// Dictionary users of every tenant.
  #[must_use]
  pub fn dict_user_li(&self) -> Vec<DictUser> {
    self.account_li.iter().map(AclAccount::dict_user).collect()
  }

  /// Privilege grants of every tenant.
  #[must_use]
  pub fn grant_li(&self) -> &[DictGrant] {
    &self.grant_li
  }

  /// Whether one account exists inside `tenant_id`.
  #[must_use]
  pub fn has_account(&self, tenant_id: TenantId, name: &str, host: &str) -> bool {
    self.find(tenant_id, name, host).is_some()
  }

  /// `GRANT` statements of one account.
  #[must_use]
  pub fn grant_sql_li(&self, tenant_id: TenantId, name: &str, host: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut global = PrivFlag::NONE;
    let mut global_grant = false;
    for grant in &self.grant_li {
      if grant.tenant_id != tenant_id || grant.user != name || grant.host != host {
        continue;
      }
      if grant.scope == DictScope::Global {
        global |= grant.priv_flag;
        global_grant |= grant.grant_option;
      } else {
        out.push(grant_sql(grant));
      }
    }
    if global.is_empty() {
      out.insert(0, format!("GRANT USAGE ON *.* TO '{}'@'{}'", name, host));
    } else {
      out.insert(0, global_sql(name, host, global, global_grant));
    }
    out
  }

  /// Borrows one account.
  fn find(&self, tenant_id: TenantId, name: &str, host: &str) -> Option<&AclAccount> {
    self.account_li.iter().find(|account| {
      account.tenant_id == tenant_id && account.name == name && account.host == host
    })
  }

  /// Mutably borrows one account.
  fn find_mut(&mut self, tenant_id: TenantId, name: &str, host: &str) -> Option<&mut AclAccount> {
    self.account_li.iter_mut().find(|account| {
      account.tenant_id == tenant_id && account.name == name && account.host == host
    })
  }
}

/// Whether one identity is administratively privileged.
#[must_use]
pub fn is_admin(identity: &SessionIdentity) -> bool {
  identity.is_superuser || identity.scope != RoleScope::DatabaseScoped
}

/// Native `1396` diagnostic of one failed account operation.
fn operation_err(operation: &str, name: &str, host: &str) -> SqlErr {
  SqlErr::new(
    1396,
    "HY000",
    format!("Operation {operation} failed for '{name}'@'{host}'"),
  )
}

/// Renders one `GRANT ... ON <scope>` statement.
fn grant_sql(grant: &DictGrant) -> String {
  let target = format!("'{}'@'{}'", grant.user, grant.host);
  let scope = match &grant.scope {
    DictScope::Global => String::from("*.*"),
    DictScope::Database(db) => format!("`{db}`.*"),
    DictScope::Table(db, table) => format!("`{db}`.`{table}`"),
  };
  let priv_text = priv_text(grant.priv_flag);
  let option = if grant.grant_option {
    " WITH GRANT OPTION"
  } else {
    ""
  };
  format!("GRANT {priv_text} ON {scope} TO {target}{option}")
}

/// Renders one global grant.
fn global_sql(name: &str, host: &str, priv_flag: PrivFlag, grant_option: bool) -> String {
  let option = if grant_option {
    " WITH GRANT OPTION"
  } else {
    ""
  };
  format!(
    "GRANT {} ON *.* TO '{}'@'{}'{}",
    priv_text(priv_flag),
    name,
    host,
    option
  )
}

/// Renders one privilege list.
fn priv_text(flag: PrivFlag) -> String {
  if flag.contains(PrivFlag::ALL) {
    return String::from("ALL PRIVILEGES");
  }
  priv_name_li(flag).join(", ")
}
