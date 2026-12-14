//! MariaDB account and privilege DDL execution.

use anydb_base::PrivFlag;
use anydb_kv::KvClient;
use anydb_mariadb_sysview::DictScope;
use anydb_sql_ir::{DdlAction, GrantScope, UserIdent, UserSpec};

use crate::{
  acl::{GrantReq, is_admin},
  engine::{MariaDbEngine, SqlErr},
  error::{Error, Result},
  exec::Outcome,
  session::MariaDbSession,
};

/// Executes one account or privilege action.
pub(crate) fn run<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  action: &DdlAction,
) -> Result<Outcome> {
  let host = session.peer_host.as_deref().unwrap_or("%");
  engine.acl_mut().ensure_login(&session.identity, host);
  match action {
    DdlAction::CreateUser {
      if_not_exists,
      user_li,
    } => {
      require_admin(session)?;
      for user in user_li {
        create(engine, session, user, *if_not_exists)?;
      }
    }
    DdlAction::AlterUser { user_li } => {
      require_admin(session)?;
      for user in user_li {
        alter(engine, session, user)?;
      }
    }
    DdlAction::DropUser { if_exists, user_li } => {
      require_admin(session)?;
      for user in user_li {
        let (name, account_host) = account_of(user);
        engine
          .acl_mut()
          .drop_user(session.identity.tenant_id, name, account_host, *if_exists)?;
      }
    }
    DdlAction::Grant {
      priv_li,
      scope,
      user_li,
      with_grant_option,
    } => {
      require_admin(session)?;
      let flag = priv_flag(priv_li);
      let scope = dict_scope(session, scope);
      for user in user_li {
        let (name, account_host) = account_of(user);
        engine.acl_mut().grant(
          session.identity.tenant_id,
          name,
          account_host,
          GrantReq {
            scope: scope.clone(),
            priv_flag: flag,
            grant_option: *with_grant_option,
          },
        );
      }
    }
    DdlAction::Revoke {
      priv_li,
      scope,
      user_li,
    } => {
      require_admin(session)?;
      let flag = priv_flag(priv_li);
      let scope = dict_scope(session, scope);
      for user in user_li {
        let (name, account_host) = account_of(user);
        engine
          .acl_mut()
          .revoke(session.identity.tenant_id, name, account_host, &scope, flag);
      }
    }
    DdlAction::FlushPrivileges => {
      require_admin(session)?;
    }
    _ => {
      return Err(Error::from(SqlErr::new(
        1235,
        "42000",
        "This version of MariaDB doesn't yet support requested feature",
      )));
    }
  }
  Ok(Outcome::default())
}

/// Creates one account.
fn create<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  user: &UserSpec,
  if_not_exists: bool,
) -> Result<()> {
  let host = user.host.as_deref().unwrap_or("%");
  engine.acl_mut().create_user(
    session.identity.tenant_id,
    user.user.as_str(),
    host,
    user.password.as_deref(),
    if_not_exists,
  )?;
  Ok(())
}

/// Alters one account password.
fn alter<B: KvClient>(
  engine: &MariaDbEngine<B>,
  session: &MariaDbSession<B>,
  user: &UserSpec,
) -> Result<()> {
  let host = user.host.as_deref().unwrap_or("%");
  engine.acl_mut().alter_user(
    session.identity.tenant_id,
    user.user.as_str(),
    host,
    user.password.as_deref(),
  )?;
  Ok(())
}

/// Rejects one account statement from a database-scoped caller.
fn require_admin<B: KvClient>(session: &MariaDbSession<B>) -> Result<()> {
  if is_admin(&session.identity) {
    return Ok(());
  }
  Err(Error::from(SqlErr::new(
    1142,
    "42000",
    "Access denied; you need the CREATE USER privilege for this operation",
  )))
}

/// Splits one account reference into its name and host pattern.
fn account_of(user: &UserIdent) -> (&str, &str) {
  (user.user.as_str(), user.host.as_deref().unwrap_or("%"))
}

/// Maps one grant scope onto the account store scope.
fn dict_scope<B: KvClient>(session: &MariaDbSession<B>, scope: &GrantScope) -> DictScope {
  match scope {
    GrantScope::Global => DictScope::Global,
    GrantScope::Database(name) => DictScope::Database(name.as_str().to_owned()),
    GrantScope::Table(name) => {
      let table = name
        .part_li
        .last()
        .map_or_else(String::new, |ident| ident.as_str().to_owned());
      let database = name
        .part_li
        .first()
        .filter(|_| name.part_li.len() > 1)
        .map_or_else(
          || session.database().to_owned(),
          |ident| ident.as_str().to_owned(),
        );
      DictScope::Table(database, table)
    }
  }
}

/// Maps one privilege name list onto its bit set.
fn priv_flag(name_li: &[String]) -> PrivFlag {
  let mut flag = PrivFlag::NONE;
  for name in name_li {
    flag |= priv_bit(name);
  }
  if flag.is_empty() {
    PrivFlag::USAGE
  } else {
    flag
  }
}

/// Maps one privilege name onto its bit.
fn priv_bit(name: &str) -> PrivFlag {
  match name.trim().to_ascii_uppercase().as_str() {
    "ALL" | "ALL PRIVILEGES" => PrivFlag::ALL,
    "SELECT" => PrivFlag::SELECT,
    "INSERT" => PrivFlag::INSERT,
    "UPDATE" => PrivFlag::UPDATE,
    "DELETE" => PrivFlag::DELETE,
    "CREATE" => PrivFlag::CREATE,
    "DROP" => PrivFlag::TRUNCATE,
    "TRUNCATE" => PrivFlag::TRUNCATE,
    "REFERENCES" => PrivFlag::REFERENCES,
    "TRIGGER" => PrivFlag::TRIGGER,
    "CONNECT" => PrivFlag::CONNECT,
    "USAGE" => PrivFlag::USAGE,
    _ => PrivFlag::NONE,
  }
}
