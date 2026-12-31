//! Privilege argument parsing and validation helpers.

use anydb_base::{OwnedDatum, RoleId, SchemaId};

use crate::{
  datum,
  error::{Error, Result},
  scan::Scope,
  source::{
    MetaSource, PRIV_ALL, PRIV_COLUMN_ALL, PRIV_DELETE, PRIV_INSERT, PRIV_REFERENCES, PRIV_SELECT,
    PRIV_TRIGGER, PRIV_TRUNCATE, PRIV_UPDATE,
  },
};

pub(super) fn as_oid(datum: &OwnedDatum) -> Option<u32> {
  datum::as_i64(datum).and_then(|raw| u32::try_from(raw).ok())
}

pub(super) const UPDATABLE_INSERT: i32 = 8;
pub(super) const UPDATABLE_UPDATE: i32 = 4;
pub(super) const UPDATABLE_DELETE: i32 = 16;
pub(super) const UPDATABLE_ALL: i32 = UPDATABLE_INSERT | UPDATABLE_UPDATE | UPDATABLE_DELETE;

pub(in crate::func) type PrivilegeArgLi<'a> =
  (Option<&'a OwnedDatum>, &'a OwnedDatum, &'a OwnedDatum);

pub(super) fn privilege_args<'b>(
  function: &str,
  arg_li: &'b [OwnedDatum],
) -> Result<PrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    _ => Err(invalid(function, "expected two or three arguments")),
  }
}

fn parse_privilege_token_li(
  function: &str,
  raw: &str,
  allow: impl Fn(&str) -> bool,
) -> Result<Vec<String>> {
  let mut out = Vec::new();
  for part in raw.split(',') {
    let token = part.trim().to_ascii_lowercase();
    if token.is_empty() {
      continue;
    }
    if !allow(&token) {
      return Err(invalid(function, "invalid privilege type"));
    }
    out.push(if token == "all privileges" {
      String::from("all")
    } else {
      token
    });
  }
  if out.is_empty() {
    return Err(invalid(function, "privilege list is empty"));
  }
  Ok(out)
}

pub(super) fn validate_privilege_li(function: &str, raw: &str) -> Result<Vec<String>> {
  parse_privilege_token_li(function, raw, |token| {
    matches!(
      (function, token),
      (
        "has_database_privilege",
        "connect" | "create" | "temporary" | "temp" | "all" | "all privileges"
      ) | (
        "has_schema_privilege",
        "create" | "usage" | "all" | "all privileges"
      ) | (
        "has_function_privilege",
        "execute" | "all" | "all privileges"
      ) | (
        "has_sequence_privilege",
        "usage" | "select" | "update" | "all" | "all privileges"
      ) | (
        "has_parameter_privilege",
        "set" | "alter system" | "all" | "all privileges"
      )
    )
  })
}

/// Splits the overloaded table-privilege argument forms.
pub(in crate::func) fn table_privilege_args<'b>(
  function: &str,
  arg_li: &'b [OwnedDatum],
) -> Result<PrivilegeArgLi<'b>> {
  match arg_li {
    [object, privilege] => Ok((None, object, privilege)),
    [object, _, privilege] if function == "has_column_privilege" => Ok((None, object, privilege)),
    [role, object, _, privilege] if function == "has_column_privilege" => {
      Ok((Some(role), object, privilege))
    }
    [role, object, privilege] => Ok((Some(role), object, privilege)),
    _ => Err(invalid(function, "expected two to four arguments")),
  }
}

/// Extracts the column selector argument when `function` is `has_column_privilege`.
pub(in crate::func) fn column_privilege_arg<'b>(
  function: &str,
  arg_li: &'b [OwnedDatum],
) -> Option<&'b OwnedDatum> {
  if function != "has_column_privilege" {
    return None;
  }
  match arg_li {
    [_, col, _] => Some(col),
    [_, _, col, _] => Some(col),
    _ => None,
  }
}

/// Validates a table or column privilege list.
pub(in crate::func) fn validate_table_privilege_li(
  function: &str,
  raw: &str,
) -> Result<Vec<String>> {
  let column_level = function != "has_table_privilege";
  parse_privilege_token_li(function, raw, |token| {
    table_privilege_bit(token, column_level) != 0
  })
}

pub(super) fn table_privilege_bit(token: &str, column_level: bool) -> u16 {
  match (column_level, token) {
    (_, "select") => PRIV_SELECT,
    (_, "insert") => PRIV_INSERT,
    (_, "update") => PRIV_UPDATE,
    (_, "references") => PRIV_REFERENCES,
    (true, "all" | "all privileges") => PRIV_COLUMN_ALL,
    (false, "delete") => PRIV_DELETE,
    (false, "truncate") => PRIV_TRUNCATE,
    (false, "trigger") => PRIV_TRIGGER,
    (false, "all" | "all privileges") => PRIV_ALL,
    _ => 0,
  }
}

/// Whether `user` inherits `target` through the role membership edges.
pub(super) fn inherits_role(pair_li: &[(String, String)], user: &str, target: &str) -> bool {
  if user == target {
    return true;
  }
  let mut visited = vec![user];
  let mut frontier = vec![user];
  while let Some(current) = frontier.pop() {
    for (role, member) in pair_li {
      if member != current {
        continue;
      }
      if role == target {
        return true;
      }
      if !visited.contains(&role.as_str()) {
        visited.push(role.as_str());
        frontier.push(role.as_str());
      }
    }
  }
  false
}

pub(in crate::func) fn invalid(function: &str, reason: &'static str) -> Error {
  Error::InvalidArgument {
    function: String::from(function),
    reason,
  }
}

/// Owning role of one schema-scoped object: its schema owner, or the database
/// owner when the schema row is unavailable.
pub(super) fn schema_owner_id<S: MetaSource>(
  source: &S,
  scope: Scope,
  schema_id: SchemaId,
) -> Option<RoleId> {
  source
    .schema_by_id(scope.org, scope.db, schema_id)
    .map(|schema| schema.owner_role_id)
    .or_else(|| {
      source
        .database_by_id(scope.org, scope.db)
        .map(|database| database.owner_role_id)
    })
}
