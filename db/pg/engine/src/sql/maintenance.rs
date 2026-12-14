//! `ANALYZE` target parsing and catalog resolution.

use anydb_kv::KvClient;

use super::*;

impl<B: KvClient> EmbedSqlSession<B> {
  /// Collects statistics for `ANALYZE` / `ANALYSE`.
  ///
  /// Statistics are maintenance data, so they commit through an auxiliary
  /// transaction even when the statement runs inside an explicit transaction.
  pub(super) async fn exec_analyze(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    if abort.is_aborted() {
      return Err(pg_error(SQLSTATE_QUERY_CANCELED, "canceling statement"));
    }
    let spec_li = parse_analyze_spec(text)?;
    let target_li = self.analyze_target_li(&spec_li)?;
    if target_li.is_empty() {
      self.output.out_tag = String::from("ANALYZE");
      return Ok(());
    }
    let txn_rc = Rc::new(Mutex::new(
      self
        .engine
        .begin_aux_txn(budget)
        .await
        .map_err(store_diag)?,
    ));
    let outcome =
      execute_analyze(&self.engine, Rc::clone(&txn_rc), &target_li, budget, abort).await;
    match outcome {
      Ok(()) => {
        let mut txn = txn_rc.lock().await;
        txn.commit().await.map_err(store_diag)?;
        self.output.out_tag = String::from("ANALYZE");
        Ok(())
      }
      Err(err) => {
        let mut txn = txn_rc.lock().await;
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Resolves parsed `ANALYZE` targets against the session catalog.
  pub(super) fn analyze_target_li(&self, spec_li: &[AnalyzeSpec]) -> PgResult<Vec<AnalyzeTarget>> {
    let dir = self.engine.catalog.dir.borrow();
    if spec_li.is_empty() {
      let mut out = Vec::new();
      for (_, embed) in dir.table_li(self.identity.auth.tenant_id, self.identity.auth.db_id) {
        if self.identity.auth.is_superuser || embed.meta.owner == self.identity.auth.role_id {
          out.push(analyze_target(embed.meta.clone(), &[])?);
        }
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(spec_li.len());
    for spec in spec_li {
      let Some(embed) = analyze_relation(
        &dir,
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        &spec.part_li,
      ) else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_TABLE,
          format!("relation \"{}\" does not exist", spec.part_li.join(".")),
        ));
      };
      if !self.identity.auth.is_superuser && embed.meta.owner != self.identity.auth.role_id {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          format!("must be owner of table {}", embed.meta.name.as_str()),
        ));
      }
      out.push(analyze_target(embed.meta.clone(), &spec.col_li)?);
    }
    Ok(out)
  }
}
/// One parsed `ANALYZE` relation target.
pub(super) struct AnalyzeSpec {
  /// Identifier parts of the relation, outermost schema first.
  part_li: Vec<String>,
  /// Explicit column names; empty analyzes every column.
  col_li: Vec<String>,
}

/// Resolves one parsed relation path against the catalog directory.
pub(super) fn analyze_relation<'a>(
  dir: &'a TenantCatalog,
  tenant_id: TenantId,
  db_id: DatabaseId,
  part_li: &[String],
) -> Option<&'a EmbedTable> {
  let name = part_li.last()?;
  if part_li.len() < 2 {
    return dir.table(tenant_id, db_id, name);
  }
  let schema_name = part_li.get(part_li.len() - 2)?;
  let schema = dir.schema(tenant_id, db_id, schema_name)?;
  dir.table_in(tenant_id, db_id, schema.schema_id, name)
}

/// Parses `ANALYZE` / `ANALYSE [(options)] [table [(columns)] [, ...]]`.
pub(super) fn parse_analyze_spec(text: &str) -> PgResult<Vec<AnalyzeSpec>> {
  let rest = text.get(7..).unwrap_or_default().trim();
  let rest = if let Some(after) = rest.strip_prefix('(') {
    let Some((_, tail)) = after.split_once(')') else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "ANALYZE option list is not closed",
      ));
    };
    tail.trim()
  } else {
    rest
  };
  if rest.is_empty() {
    return Ok(Vec::new());
  }
  let mut out = Vec::new();
  for part in util::split_top_level(rest, ',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    let (table_raw, col_raw) = split_analyze_column_li(part)?;
    let Some(part_li) = analyze_ident_part_li(table_raw) else {
      return Err(pg_error(
        SQLSTATE_SYNTAX_ERROR,
        "ANALYZE relation name is empty",
      ));
    };
    let mut col_name_li = Vec::new();
    if let Some(col_li) = col_raw {
      for col in util::split_top_level(col_li, ',') {
        let col = col.trim();
        if col.is_empty() {
          continue;
        }
        let Some(name) = unquote_analyze_ident(col) else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "ANALYZE column name is empty",
          ));
        };
        col_name_li.push(name);
      }
    }
    out.push(AnalyzeSpec {
      part_li,
      col_li: col_name_li,
    });
  }
  Ok(out)
}

/// Splits one `relation [(columns)]` item at the first unquoted `(`.
pub(super) fn split_analyze_column_li(part: &str) -> PgResult<(&str, Option<&str>)> {
  let mut quoted = false;
  for (idx, byte) in part.bytes().enumerate() {
    match byte {
      b'"' => quoted = !quoted,
      b'(' if !quoted => {
        let tail = &part[idx + 1..];
        let Some(col_li) = tail.trim_end().strip_suffix(')') else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "ANALYZE column list is not closed",
          ));
        };
        return Ok((part[..idx].trim(), Some(col_li)));
      }
      _ => {}
    }
  }
  Ok((part.trim(), None))
}

/// Splits a relation path on unquoted dots and normalizes each identifier.
pub(super) fn analyze_ident_part_li(raw: &str) -> Option<Vec<String>> {
  let mut out = Vec::new();
  let mut quoted = false;
  let mut start = 0_usize;
  for (idx, byte) in raw.bytes().enumerate() {
    match byte {
      b'"' => quoted = !quoted,
      b'.' if !quoted => {
        out.push(unquote_analyze_ident(&raw[start..idx])?);
        start = idx + 1;
      }
      _ => {}
    }
  }
  out.push(unquote_analyze_ident(&raw[start..])?);
  Some(out)
}

/// Resolves one relation and its column names into an analyze target.
pub(super) fn analyze_target(meta: TableMeta, col_name_li: &[String]) -> PgResult<AnalyzeTarget> {
  let column_id_li = if col_name_li.is_empty() {
    meta
      .column_li
      .iter()
      .filter(|col| !col.dropped)
      .map(|col| col.col_id)
      .collect()
  } else {
    let mut out = Vec::with_capacity(col_name_li.len());
    for name in col_name_li {
      let Some(col) = meta
        .column_li
        .iter()
        .find(|col| !col.dropped && col.name.as_str().eq_ignore_ascii_case(name))
      else {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_COLUMN,
          format!(
            "column \"{name}\" of relation \"{}\" does not exist",
            meta.name.as_str()
          ),
        ));
      };
      out.push(col.col_id);
    }
    out
  };
  Ok(AnalyzeTarget { meta, column_id_li })
}

/// Normalizes one bare or double-quoted identifier.
pub(super) fn unquote_analyze_ident(raw: &str) -> Option<String> {
  let raw = raw.trim();
  let quoted = raw.len() >= 2 && raw.starts_with('"') && raw.ends_with('"');
  let inner = if quoted { &raw[1..raw.len() - 1] } else { raw };
  let out = inner.replace("\"\"", "\"");
  (!out.is_empty()).then_some(if quoted {
    out
  } else {
    out.to_ascii_lowercase()
  })
}
