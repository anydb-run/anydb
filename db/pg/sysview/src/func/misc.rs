//! Auxiliary information-schema functions: visibility, identifiers and serials.

use anydb_base::DatabaseId;
use ihash::HashMap;

use super::*;
use crate::source::RoutineMeta;

struct FnIdentity {
  schema: SchemaId,
  name: String,
  arg_ty_li: Vec<u32>,
}

pub(super) struct SchemaCache {
  by_oid: HashMap<u32, SchemaId>,
  by_name: HashMap<String, SchemaId>,
}

impl SchemaCache {
  fn load<S: MetaSource>(source: &S, org: OrgId, db: DatabaseId) -> Self {
    let mut by_oid = HashMap::default();
    let mut by_name = HashMap::default();
    let mut index = 0;
    while let Some(schema) = source.schema_at(org, db, index) {
      by_oid
        .entry(schema_pg_oid(schema.schema_id))
        .or_insert(schema.schema_id);
      by_name
        .entry(schema.name.as_str().to_ascii_lowercase())
        .or_insert(schema.schema_id);
      index += 1;
    }
    Self { by_oid, by_name }
  }
}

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

  /// Resolves a `pg_type` entry's `(schema_id, typname)` if `oid` exists.
  fn type_identity(&self, oid: u32) -> Option<(SchemaId, String)> {
    if let Some(row) = dict::type_by_oid(oid) {
      return Some((PG_CATALOG_SCHEMA_ID, String::from(row.name)));
    }
    let org = self.org();
    let db = self.db();
    if let Some(item) = self.source.enum_by_oid(org, db, oid) {
      let name = if oid == item.array_oid {
        format!("_{}", item.name.as_str())
      } else {
        item.name.to_string()
      };
      return Some((item.schema_id, name));
    }
    if (oid & 0x8000_0000) != 0 {
      let rel_oid = oid ^ 0x8000_0000;
      if let Some(table) = self.source.table_by_oid(org, db, rel_oid) {
        return Some((table.meta.schema_id, table.meta.name.to_string()));
      }
      if let Some(view) = self.source.view_by_oid(org, db, rel_oid) {
        return Some((view.schema_id, view.name.to_string()));
      }
    }
    None
  }

  fn view_exists_in_schema(&self, schema_id: SchemaId, name: &str) -> bool {
    let org = self.org();
    let db = self.db();
    let mut index = 0;
    while let Some(view) = self.source.view_at(org, db, index) {
      if view.schema_id == schema_id && view.name.as_str() == name {
        return true;
      }
      index += 1;
    }
    false
  }

  /// Whether one type OID exists and is visible in the current `search_path`.
  pub(super) fn type_is_visible(&self, oid: u32) -> Option<bool> {
    let (typ_schema_id, typ_name) = self.type_identity(oid)?;
    let mut schema_cache: Option<SchemaCache> = None;
    let path_ids = self.search_path_schema_ids(&mut schema_cache);
    // Quick exit: unless the type lives in pg_catalog or an active
    // search_path schema, it cannot be visible (matches PG TypeIsVisibleExt).
    if typ_schema_id != PG_CATALOG_SCHEMA_ID && !path_ids.contains(&typ_schema_id) {
      return Some(false);
    }
    let org = self.org();
    let db = self.db();
    for schema_id in path_ids {
      if schema_id == typ_schema_id {
        return Some(true);
      }
      let shadowed = if schema_id == PG_CATALOG_SCHEMA_ID {
        dict::type_by_name(&typ_name).is_some()
      } else {
        self
          .source
          .enum_by_name(org, db, schema_id, &typ_name)
          .is_some()
          || typ_name
            .strip_prefix('_')
            .is_some_and(|base| self.source.enum_by_name(org, db, schema_id, base).is_some())
          || self
            .source
            .table_by_name(org, db, schema_id, &typ_name)
            .is_some()
          || self.view_exists_in_schema(schema_id, &typ_name)
      };
      if shadowed {
        return Some(false);
      }
    }
    Some(false)
  }

  fn system_routine_schema_id(namespace_oid: u32) -> Option<SchemaId> {
    if namespace_oid == 11 {
      return Some(PG_CATALOG_SCHEMA_ID);
    }
    if namespace_oid == 0 || namespace_oid == 2_200 {
      return Some(SchemaId::new(1));
    }
    if namespace_oid == schema_pg_oid(INFORMATION_SCHEMA_ID) {
      return Some(INFORMATION_SCHEMA_ID);
    }
    if namespace_oid == ANYDB_SCHEMA_OID {
      return Some(ANYDB_SCHEMA_ID);
    }
    if namespace_oid == schema_pg_oid(CRON_SCHEMA_ID) {
      return Some(CRON_SCHEMA_ID);
    }
    None
  }

  fn system_schema_id(name: &str) -> Option<SchemaId> {
    if name.eq_ignore_ascii_case(PG_CATALOG) {
      return Some(PG_CATALOG_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(INFORMATION_SCHEMA) {
      return Some(INFORMATION_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(ANYDB_SCHEMA) {
      return Some(ANYDB_SCHEMA_ID);
    }
    if name.eq_ignore_ascii_case(CRON_SCHEMA) {
      return Some(CRON_SCHEMA_ID);
    }
    None
  }

  fn cached_routine_schema_id(
    &self,
    namespace_oid: u32,
    cache: &mut Option<SchemaCache>,
  ) -> Option<SchemaId> {
    if let Some(id) = Self::system_routine_schema_id(namespace_oid) {
      return Some(id);
    }
    let loaded = cache.get_or_insert_with(|| SchemaCache::load(self.source, self.org(), self.db()));
    loaded.by_oid.get(&namespace_oid).copied()
  }

  pub(super) fn cached_schema_id(
    &self,
    name: &str,
    cache: &mut Option<SchemaCache>,
  ) -> Option<SchemaId> {
    if let Some(id) = Self::system_schema_id(name) {
      return Some(id);
    }
    let loaded = cache.get_or_insert_with(|| SchemaCache::load(self.source, self.org(), self.db()));
    if name.bytes().any(|byte| byte.is_ascii_uppercase()) {
      loaded.by_name.get(&name.to_ascii_lowercase()).copied()
    } else {
      loaded.by_name.get(name).copied()
    }
  }

  /// Resolves a `pg_proc` entry's `(schema, name, arg_ty_li)` if `oid` exists.
  fn function_identity(
    &self,
    oid: u32,
    routine_li: &mut Option<Vec<RoutineMeta>>,
    schema_cache: &mut Option<SchemaCache>,
  ) -> Option<FnIdentity> {
    if let Some(row) = dict::proc_by_oid(oid) {
      return Some(FnIdentity {
        schema: PG_CATALOG_SCHEMA_ID,
        name: String::from(row.name),
        arg_ty_li: row.arg_li.to_vec(),
      });
    }
    let list = routine_li.get_or_insert_with(|| self.source.routine_li(self.org(), self.db()));
    let routine = list.iter().find(|routine| routine.oid == oid)?;
    let schema = self.cached_routine_schema_id(routine.namespace_oid, schema_cache)?;
    Some(FnIdentity {
      schema,
      name: routine.name.clone(),
      arg_ty_li: routine.arg_ty_li.clone(),
    })
  }

  /// Whether one function OID exists and is visible in the current `search_path`.
  pub(super) fn function_is_visible(&self, oid: u32) -> Option<bool> {
    let mut routine_li: Option<Vec<RoutineMeta>> = None;
    let mut schema_cache: Option<SchemaCache> = None;
    let target = self.function_identity(oid, &mut routine_li, &mut schema_cache)?;
    let path_ids = self.search_path_schema_ids(&mut schema_cache);
    if target.schema != PG_CATALOG_SCHEMA_ID && !path_ids.contains(&target.schema) {
      return Some(false);
    }
    let mut shadow_schemas: Option<HashSet<SchemaId>> = None;
    for schema_id in path_ids {
      if schema_id == target.schema {
        return Some(true);
      }
      let shadowed = if schema_id == PG_CATALOG_SCHEMA_ID {
        dict::PROC_LI
          .iter()
          .any(|row| row.name == target.name && row.arg_li == target.arg_ty_li.as_slice())
      } else {
        let shadowed_set = shadow_schemas.get_or_insert_with(|| {
          let list =
            routine_li.get_or_insert_with(|| self.source.routine_li(self.org(), self.db()));
          let mut set = HashSet::default();
          for routine in list.iter() {
            if routine.name == target.name
              && routine.arg_ty_li == target.arg_ty_li
              && let Some(id) =
                self.cached_routine_schema_id(routine.namespace_oid, &mut schema_cache)
            {
              set.insert(id);
            }
          }
          set
        });
        shadowed_set.contains(&schema_id)
      };
      if shadowed {
        return Some(false);
      }
    }
    Some(false)
  }

  /// Splits a qualified identifier into its array of normalized segments.
  ///
  /// Quoted segments keep their case and unescape `""`; unquoted segments lose
  /// surrounding whitespace and fold to lower case. `strict` (the PostgreSQL
  /// default) rejects trailing junk after the last identifier; when false, a
  /// trailing dot yields an empty final element.
  pub(super) fn parse_ident(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if nullable(arg_li, 0) {
      return Ok(OwnedDatum::Null);
    }
    let raw = self.text_arg(arg_li, 0, "parse_ident")?;
    let strict = arg_li.get(1).and_then(datum::as_bool).unwrap_or(true);
    let part_li = parse_ident_part_li(raw, strict).ok_or_else(|| Error::InvalidArgument {
      function: String::from("parse_ident"),
      reason: "malformed qualified identifier",
    })?;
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
    let Some(col) = meta.column_li.iter().find(|col| {
      !col.dropped && col.state.is_public() && col.name.as_str().eq_ignore_ascii_case(column)
    }) else {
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

/// Whether `user` reaches `target` through two membership sources combined.
///
/// Names are folded to lower case and the visited set contains normalized
/// names, so multi-hop edges that alternate between the session snapshot and
/// the catalog source still terminate on cycles.
pub(super) fn role_is_member_multi(
  first_li: &[(String, String)],
  second_li: &[(String, String)],
  user: &str,
  target: &str,
) -> bool {
  if user.eq_ignore_ascii_case(target) {
    return true;
  }
  let user_lower = user.to_ascii_lowercase();
  let target_lower = target.to_ascii_lowercase();
  let mut visited: HashSet<String> = HashSet::default();
  visited.insert(user_lower.clone());
  let mut frontier = vec![user_lower];
  while let Some(current) = frontier.pop() {
    for (grant, member) in first_li.iter().chain(second_li) {
      if !member.eq_ignore_ascii_case(&current) {
        continue;
      }
      let grant_lower = grant.to_ascii_lowercase();
      if grant_lower == target_lower {
        return true;
      }
      if visited.insert(grant_lower.clone()) {
        frontier.push(grant_lower);
      }
    }
  }
  false
}

/// Whether `user` reaches `target` through the org role membership graph.
pub(super) fn role_is_member(pair_li: &[(String, String)], user: &str, target: &str) -> bool {
  // Fold role names to lower case in `visited` so cycles across mixed-case
  // spellings terminate just like `role_is_member_multi`.
  role_is_member_multi(pair_li, &[], user, target)
}

impl<'a, S: MetaSource> SysFuncEval<'a, S> {
  /// Formats a PostgreSQL template string supporting `%s`, `%I`, `%L`, `%%`
  /// and optional positional indices such as `%1$I`.
  pub(super) fn format_pg(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if nullable(arg_li, 0) {
      return Ok(OwnedDatum::Null);
    }
    let fmt = self.text_arg(arg_li, 0, "format")?;
    let mut out = String::with_capacity(fmt.len());
    let byte_li = fmt.as_bytes();
    let mut idx = 0usize;
    let mut next_arg = 1usize;
    while idx < byte_li.len() {
      if byte_li[idx] != b'%' {
        let ch = fmt[idx..].chars().next().unwrap_or('\0');
        out.push(ch);
        idx += ch.len_utf8();
        continue;
      }
      idx += 1;
      if byte_li.get(idx) == Some(&b'%') {
        out.push('%');
        idx += 1;
        continue;
      }
      let num_start = idx;
      while idx < byte_li.len() && byte_li[idx].is_ascii_digit() {
        idx += 1;
      }
      let arg_pos = if idx > num_start && byte_li.get(idx) == Some(&b'$') {
        let pos: usize = fmt[num_start..idx]
          .parse()
          .ok()
          .filter(|&v: &usize| v >= 1)
          .ok_or_else(|| Error::InvalidArgument {
            function: String::from("format"),
            reason: "invalid format argument position",
          })?;
        idx += 1;
        pos
      } else {
        idx = num_start;
        let pos = next_arg;
        next_arg += 1;
        pos
      };
      let Some(&spec) = byte_li.get(idx) else {
        return Err(Error::InvalidArgument {
          function: String::from("format"),
          reason: "unterminated format specifier",
        });
      };
      idx += 1;
      let val = arg_li.get(arg_pos).ok_or_else(|| Error::InvalidArgument {
        function: String::from("format"),
        reason: "too few arguments for format()",
      })?;
      match spec {
        b's' => {
          if !val.is_null() {
            out.push_str(&format_datum_text(val));
          }
        }
        b'I' => {
          if val.is_null() {
            return Err(Error::NullNotAllowed(
              "null values cannot be formatted as an SQL identifier",
            ));
          }
          out.push_str(&quote_ident(&format_datum_text(val)));
        }
        b'L' => {
          if val.is_null() {
            out.push_str("NULL");
          } else {
            out.push_str(&quote_literal(&format_datum_text(val)));
          }
        }
        _ => {
          return Err(Error::InvalidArgument {
            function: String::from("format"),
            reason: "unrecognized conversion type specifier",
          });
        }
      }
    }
    Ok(datum::text(out))
  }

  /// Checks whether `role` holds the privilege on `target_role`.
  pub(super) fn eval_pg_has_role(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if !(2..=3).contains(&arg_li.len()) {
      return Err(Error::InvalidArgument {
        function: String::from("pg_has_role"),
        reason: "expected two or three arguments",
      });
    }
    if arg_li.iter().any(OwnedDatum::is_null) {
      return Ok(OwnedDatum::Null);
    }
    let (subject_arg, target_arg, priv_arg) = if arg_li.len() == 2 {
      (None, &arg_li[0], &arg_li[1])
    } else {
      (Some(&arg_li[0]), &arg_li[1], &arg_li[2])
    };
    // Validate the privilege string before resolving roles, matching
    // PostgreSQL's `22023` diagnostic for an unknown privilege.
    let priv_text = datum::as_text(priv_arg).ok_or_else(|| Error::InvalidArgument {
      function: String::from("pg_has_role"),
      reason: "privilege is not text",
    })?;
    let (mut member, mut usage, mut switch) = (false, false, false);
    for part in priv_text.split(',') {
      let token = part.trim();
      if token.is_empty() {
        continue;
      }
      if token.eq_ignore_ascii_case("MEMBER") {
        member = true;
      } else if token.eq_ignore_ascii_case("USAGE") {
        usage = true;
      } else if token.eq_ignore_ascii_case("SET") {
        switch = true;
      } else {
        return Err(Error::InvalidArgument {
          function: String::from("pg_has_role"),
          reason: "invalid privilege type",
        });
      }
    }
    if !(member || usage || switch) {
      return Err(Error::InvalidArgument {
        function: String::from("pg_has_role"),
        reason: "privilege list is empty",
      });
    }
    let (subject_name, subject_super) = match subject_arg {
      Some(arg) => self
        .resolve_role_identity(arg)
        .ok_or_else(|| Error::NotFound(String::from("role")))?,
      None => (
        self.ctx.session.user_name.clone(),
        self.ctx.session.is_superuser,
      ),
    };
    let (target_name, _) = self
      .resolve_role_identity(target_arg)
      .ok_or_else(|| Error::NotFound(String::from("role")))?;
    if subject_super {
      return Ok(OwnedDatum::Bool(true));
    }
    let org = self.org();
    if subject_name == target_name
      || ((usage || member)
        && role_is_member_multi(
          &self.ctx.role_member_li,
          self.source.role_member_li(org),
          &subject_name,
          &target_name,
        ))
    {
      return Ok(OwnedDatum::Bool(true));
    }
    // MEMBER includes non-inheriting grants. SET must follow a chain of SET-enabled edges.
    if member || switch {
      let oid = |name: &str| {
        self
          .source
          .role_li(org)
          .iter()
          .find(|role| role.name == name)
          .map(|role| role.pg_oid)
      };
      if let (Some(start), Some(target)) = (oid(&subject_name), oid(&target_name)) {
        let mut visited = HashSet::default();
        let mut frontier = vec![start];
        while let Some(id) = frontier.pop() {
          if !visited.insert(id) {
            continue;
          }
          for edge in self.source.role_edge_li(org) {
            if edge.member != id || !(member || edge.can_set) {
              continue;
            }
            if edge.role == target {
              return Ok(OwnedDatum::Bool(true));
            }
            frontier.push(edge.role);
          }
        }
      }
    }
    Ok(OwnedDatum::Bool(false))
  }

  /// Evaluates PostgreSQL `hashtext(text) -> int4`.
  pub(super) fn eval_hashtext(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if arg_li.len() != 1 {
      return Err(Error::InvalidArgument {
        function: String::from("hashtext"),
        reason: "expected one text argument",
      });
    }
    if nullable(arg_li, 0) {
      return Ok(OwnedDatum::Null);
    }
    let text = self.text_arg(arg_li, 0, "hashtext")?;
    let [b0, b1, b2, b3, ..] = hash_any_extended(text.as_bytes(), 0).to_le_bytes();
    Ok(OwnedDatum::Int4(i32::from_le_bytes([b0, b1, b2, b3])))
  }

  /// Evaluates PostgreSQL `hashtextextended(text, int8) -> int8`.
  pub(super) fn eval_hashtextextended(&self, arg_li: &[OwnedDatum]) -> Result<OwnedDatum> {
    if arg_li.len() != 2 {
      return Err(Error::InvalidArgument {
        function: String::from("hashtextextended"),
        reason: "expected text and 64-bit seed",
      });
    }
    if nullable(arg_li, 0) || nullable(arg_li, 1) {
      return Ok(OwnedDatum::Null);
    }
    let text = self.text_arg(arg_li, 0, "hashtextextended")?;
    let seed = datum::as_i64(&arg_li[1]).ok_or(Error::InvalidArgument {
      function: String::from("hashtextextended"),
      reason: "seed must be integer",
    })?;
    let hashed = hash_any_extended(text.as_bytes(), u64::from_le_bytes(seed.to_le_bytes()));
    Ok(OwnedDatum::Int8(i64::from_le_bytes(hashed.to_le_bytes())))
  }

  fn resolve_role_identity(&self, arg: &OwnedDatum) -> Option<(String, bool)> {
    let org = self.org();
    if let OwnedDatum::Text(name) = arg {
      let raw = name.as_str();
      return self
        .source
        .role_li(org)
        .iter()
        .find(|role| role.name.as_str().eq_ignore_ascii_case(raw))
        .map(|role| (role.name.as_str().to_owned(), role.superuser));
    }
    let oid = datum::as_i64(arg).and_then(|raw| u32::try_from(raw).ok())?;
    let role = self.source.role_by_oid(org, oid)?;
    Some((role.name.as_str().to_owned(), role.superuser))
  }
}

fn format_datum_text(val: &OwnedDatum) -> String {
  // Share the executor's PostgreSQL text output so dates, timestamps, times,
  // intervals, bytea, jsonb, arrays and vectors never leak debug syntax.
  anydb_exec::datum_text(val)
}

#[inline]
fn jenkins_mix(a: &mut u32, b: &mut u32, c: &mut u32) {
  *a = a.wrapping_sub(*c);
  *a ^= c.rotate_left(4);
  *c = c.wrapping_add(*b);
  *b = b.wrapping_sub(*a);
  *b ^= a.rotate_left(6);
  *a = a.wrapping_add(*c);
  *c = c.wrapping_sub(*b);
  *c ^= b.rotate_left(8);
  *b = b.wrapping_add(*a);
  *a = a.wrapping_sub(*c);
  *a ^= c.rotate_left(16);
  *c = c.wrapping_add(*b);
  *b = b.wrapping_sub(*a);
  *b ^= a.rotate_left(19);
  *a = a.wrapping_add(*c);
  *c = c.wrapping_sub(*b);
  *c ^= b.rotate_left(4);
  *b = b.wrapping_add(*a);
}

#[inline]
fn jenkins_final(a: &mut u32, b: &mut u32, c: &mut u32) {
  *c ^= *b;
  *c = c.wrapping_sub(b.rotate_left(14));
  *a ^= *c;
  *a = a.wrapping_sub(c.rotate_left(11));
  *b ^= *a;
  *b = b.wrapping_sub(a.rotate_left(25));
  *c ^= *b;
  *c = c.wrapping_sub(b.rotate_left(16));
  *a ^= *c;
  *a = a.wrapping_sub(c.rotate_left(4));
  *b ^= *a;
  *b = b.wrapping_sub(a.rotate_left(14));
  *c ^= *b;
  *c = c.wrapping_sub(b.rotate_left(24));
}

/// Pure-safe implementation of PostgreSQL's `hash_any_extended` lookup3 mix.
fn hash_any_extended(byte_li: &[u8], seed: u64) -> u64 {
  let len_u32 = u32::try_from(byte_li.len()).unwrap_or(u32::MAX);
  let mut a = 0x9e37_79b9_u32
    .wrapping_add(len_u32)
    .wrapping_add(3_923_095);
  let mut b = a;
  let mut c = a;
  if seed != 0 {
    let [s0, s1, s2, s3, s4, s5, s6, s7] = seed.to_le_bytes();
    a = a.wrapping_add(u32::from_le_bytes([s4, s5, s6, s7]));
    b = b.wrapping_add(u32::from_le_bytes([s0, s1, s2, s3]));
    jenkins_mix(&mut a, &mut b, &mut c);
  }
  let (chunks, tail) = byte_li.as_chunks::<12>();
  for &[x0, x1, x2, x3, y0, y1, y2, y3, z0, z1, z2, z3] in chunks {
    a = a.wrapping_add(u32::from_le_bytes([x0, x1, x2, x3]));
    b = b.wrapping_add(u32::from_le_bytes([y0, y1, y2, y3]));
    c = c.wrapping_add(u32::from_le_bytes([z0, z1, z2, z3]));
    jenkins_mix(&mut a, &mut b, &mut c);
  }
  let mut padded = [0u8; 12];
  let ab_len = tail.len().min(8);
  padded[..ab_len].copy_from_slice(&tail[..ab_len]);
  if tail.len() > 8 {
    // PostgreSQL reserves the lowest byte of `c` in the tail switch:
    // k[8] << 8, k[9] << 16, k[10] << 24.
    padded[9..9 + (tail.len() - 8)].copy_from_slice(&tail[8..]);
  }
  let [x0, x1, x2, x3, y0, y1, y2, y3, z0, z1, z2, z3] = padded;
  a = a.wrapping_add(u32::from_le_bytes([x0, x1, x2, x3]));
  b = b.wrapping_add(u32::from_le_bytes([y0, y1, y2, y3]));
  c = c.wrapping_add(u32::from_le_bytes([z0, z1, z2, z3]));
  jenkins_final(&mut a, &mut b, &mut c);
  (u64::from(b) << 32) | u64::from(c)
}
