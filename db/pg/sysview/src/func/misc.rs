//! Auxiliary information-schema functions: visibility, identifiers and serials.

use super::*;

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Resolves a relation argument that may be an OID or a regclass name.
  pub(super) fn relation_oid_arg(&self, arg: Option<&OwnedDatum>) -> u32 {
    match arg {
      Some(OwnedDatum::Text(name)) => self.regclass_oid(name.as_str()).unwrap_or(0),
      Some(other) => datum::as_i64(other)
        .and_then(|raw| u32::try_from(raw).ok())
        .unwrap_or(0),
      None => 0,
    }
  }

  /// Whether one type OID names a built-in or user-defined type in scope.
  pub(super) fn type_is_visible(&self, oid: u32) -> bool {
    dict::type_by_oid(oid).is_some()
      || self
        .find_in_scope(|tenant, db| self.source.enum_by_oid(tenant, db, oid))
        .is_some()
  }

  /// Whether one function OID names a built-in or user-defined routine in scope.
  pub(super) fn function_is_visible(&self, oid: u32) -> bool {
    dict::proc_by_oid(oid).is_some()
      || self
        .source
        .routine_li(self.tenant(), self.db())
        .iter()
        .any(|routine| routine.oid == oid)
  }

  pub(super) fn parse_ident(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if nullable(arg_li, 0) {
      return Ok(OwnedDatum::Null);
    }
    let raw = self.text_arg(arg_li, 0, "parse_ident")?;
    let strict = arg_li.get(1).and_then(datum::as_bool).unwrap_or(false);
    let mut part_li = Vec::new();
    let mut current = String::new();
    let mut iter = raw.chars().peekable();
    let mut in_quote = false;
    while let Some(ch) = iter.next() {
      if in_quote {
        if ch == '"' {
          if iter.peek() == Some(&'"') {
            let _ = iter.next();
            current.push('"');
          } else {
            in_quote = false;
          }
        } else {
          current.push(ch);
        }
      } else if ch == '"' {
        in_quote = true;
      } else if ch == '.' {
        part_li.push(take(&mut current));
      } else {
        current.push(ch);
      }
    }
    if in_quote || (strict && current.is_empty()) {
      return Err(Error::InvalidArgument {
        function: String::from("parse_ident"),
        reason: "malformed qualified identifier",
      });
    }
    part_li.push(current);
    let ref_li: Vec<&str> = part_li.iter().map(String::as_str).collect();
    SqlArray::from_text_slice(&ref_li)
      .map(OwnedDatum::Array)
      .map_err(|_| Error::InvalidArgument {
        function: String::from("parse_ident"),
        reason: "cannot build identifier array",
      })
  }

  pub(super) fn get_serial_sequence(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    let table = self.text_arg(arg_li, 0, "pg_get_serial_sequence")?;
    let column = self.text_arg(arg_li, 1, "pg_get_serial_sequence")?;
    let Some(oid) = self.regclass_oid(table) else {
      return Ok(OwnedDatum::Null);
    };
    let Some(meta) = self.table_by_oid(oid) else {
      return Ok(OwnedDatum::Null);
    };
    let Some(col) = meta
      .column_li
      .iter()
      .find(|col| col.name.as_str().eq_ignore_ascii_case(column))
    else {
      return Ok(OwnedDatum::Null);
    };
    let sequence = col
      .default_val
      .as_ref()
      .and_then(datum::to_text)
      .and_then(|text| nextval_sequence(&text).map(str::to_owned));
    Ok(sequence.map_or(OwnedDatum::Null, |name| datum::text(name.as_str())))
  }
}

/// Extracts the sequence name from a `nextval('...')` column default.
fn nextval_sequence(default: &str) -> Option<&str> {
  let start = default.find("nextval(")? + "nextval(".len();
  let rest = default.get(start..)?;
  let open = rest.find('\'')? + 1;
  let after = rest.get(open..)?;
  let end = after.find('\'')?;
  let name = after.get(..end)?.trim();
  (!name.is_empty()).then_some(name)
}

/// Whether `user` reaches `target` through the tenant role membership graph.
pub(super) fn role_is_member(pair_li: &[(String, String)], user: &str, target: &str) -> bool {
  // Unquoted identifiers fold to lower case and the catalog stores role names
  // canonically, so membership comparison follows PostgreSQL's case rules.
  if user.eq_ignore_ascii_case(target) {
    return true;
  }
  let mut visited: HashSet<&str> = HashSet::default();
  visited.insert(user);
  let mut frontier = vec![user];
  while let Some(current) = frontier.pop() {
    for (grant, member) in pair_li {
      if !member.eq_ignore_ascii_case(current) {
        continue;
      }
      if grant.eq_ignore_ascii_case(target) {
        return true;
      }
      if visited.insert(grant.as_str()) {
        frontier.push(grant.as_str());
      }
    }
  }
  false
}
