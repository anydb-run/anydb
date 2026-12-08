//! Data-modifying CTE materialization and execution.

use super::*;

impl EmbedSqlSession {
  /// Executes a statement whose `WITH` clause contains data-modifying CTEs.
  ///
  /// Each modifying CTE runs first and its `RETURNING` rows are materialized
  /// into a `VALUES` CTE, so the remaining statement sees the same rows a
  /// single PostgreSQL execution would expose. Returns `false` when the
  /// statement has no data-modifying CTE.
  pub(super) async fn exec_cte_dml(&mut self, req: CteDmlReq<'_>) -> PgResult<bool> {
    let CteDmlReq {
      text,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let Ok(parsed) = parse(text) else {
      return Ok(false);
    };
    let [stmt_id] = parsed.stmt_li.as_slice() else {
      return Ok(false);
    };
    let with = stmt_with(parsed.stmt(*stmt_id));
    let Some(with) = with else {
      return Ok(false);
    };
    let cte_li = parsed.arena.list_slice(with.cte_li);
    // Only RETURNING CTEs need the materialization rewrite. A statement whose
    // modifying CTEs all discard their output runs through the normal plan,
    // where `dml_cte_li` executes them before the main query.
    if !cte_li.iter().any(|&cte_id| cte_has_return(&parsed, cte_id)) {
      return Ok(false);
    }
    let autocommit = self.txn_state != TransactionStatus::InTransaction;
    if autocommit {
      let txn = pinned(|| self.begin_txn_with(budget, self.default_isolation_level())).await?;
      self.txn = Some(Rc::new(Mutex::new(txn)));
      self.txn_state = TransactionStatus::InTransaction;
    }
    let result = Box::pin(self.run_cte_dml_phase_li(
      &parsed,
      CteDmlReq {
        text,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      },
    ))
    .await;
    if autocommit {
      let txn = self.txn.take();
      self.txn_state = TransactionStatus::Idle;
      match (&result, txn) {
        (Ok(()), Some(txn)) => {
          if let Err(err) = self.commit_txn(txn, budget).await {
            self.release_xact_advisory().await;
            self.gin_discard();
            self.clear_pending_routine();
            self.notify_buf.rollback();
            return Err(err);
          }
          self.release_xact_advisory().await;
        }
        (Err(_), Some(txn)) => {
          let _ = txn.lock().await.rollback().await;
          self.release_xact_advisory().await;
          self.gin_discard();
          self.clear_pending_routine();
          self.notify_buf.rollback();
        }
        _ => {}
      }
    }
    result.map(|()| true)
  }

  /// Resolves parameter and output types of a data-modifying CTE statement.
  ///
  /// The modifying CTEs are replaced by empty typed `VALUES` relations, which
  /// lets the binder infer the parameter types of every phase without running
  /// any data change.
  pub(super) async fn cte_dml_describe(
    &mut self,
    catalog: &EmbedCatalog,
    text: &str,
  ) -> PgResult<Option<(Rc<Vec<u32>>, Rc<Vec<String>>, Rc<Vec<SqlType>>)>> {
    let Ok(parsed) = parse(text) else {
      return Ok(None);
    };
    let [stmt_id] = parsed.stmt_li.as_slice() else {
      return Ok(None);
    };
    let Some(with) = stmt_with(parsed.stmt(*stmt_id)) else {
      return Ok(None);
    };
    let cte_li = parsed.arena.list_slice(with.cte_li);
    if !cte_li.iter().any(|&cte_id| cte_has_return(&parsed, cte_id)) {
      return Ok(None);
    }
    let mut def_li: Vec<String> = Vec::new();
    let mut replacement_li: Vec<(usize, usize, String)> = Vec::new();
    let mut inferred: Vec<u32> = Vec::new();
    for &cte_id in cte_li {
      let Node::Cte(cte) = parsed.arena.node(cte_id) else {
        continue;
      };
      if !cte_is_data_modifying(&parsed, cte_id) {
        def_li.push(cte.span.slice(text).to_owned());
        continue;
      }
      if !data_modifying_has_return(&parsed, cte.query) {
        // A modifying CTE without RETURNING has no readable output. Keep its
        // original text in the rewritten statement so its parameter casts
        // still type the statement, and let the normal plan execute it.
        continue;
      }
      let Some(span) = data_modifying_span(&parsed, cte.query) else {
        return Ok(None);
      };
      let query = span.slice(text);
      let standalone = if def_li.is_empty() {
        query.to_owned()
      } else {
        format!("WITH {} {}", def_li.join(", "), query)
      };
      let entry = self.bind_cached(catalog, &standalone)?;
      merge_param_oid_into(&mut inferred, &entry.inferred_param_li);
      let def = cte_type_def(cte.name.as_str(), &entry.col_name_li, &entry.col_ty_li);
      def_li.push(def.clone());
      replacement_li.push((cte.span.start() as usize, cte.span.end() as usize, def));
    }
    replacement_li.sort_by_key(|(start, ..)| *start);
    let rewritten = splice_replace(text, &replacement_li);
    let entry = self.bind_cached(catalog, &rewritten)?;
    merge_param_oid_into(&mut inferred, &entry.inferred_param_li);
    Ok(Some((
      Rc::new(inferred),
      Rc::clone(&entry.col_name_li),
      Rc::clone(&entry.col_ty_li),
    )))
  }

  /// Runs the two phases of [`Self::exec_cte_dml`] inside one transaction.
  pub(super) async fn run_cte_dml_phase_li(
    &mut self,
    parsed: &Parsed<'_>,
    req: CteDmlReq<'_>,
  ) -> PgResult<()> {
    let CteDmlReq {
      text,
      budget,
      abort,
      max_row,
      param_li,
      result_fmt_li,
    } = req;
    let cte_li = stmt_with(parsed.stmt(parsed.stmt_li[0]))
      .map(|with| parsed.arena.list_slice(with.cte_li))
      .unwrap_or_default();
    let mut def_li: Vec<String> = Vec::new();
    let mut replacement_li: Vec<(usize, usize, String)> = Vec::new();
    for &cte_id in cte_li {
      let Node::Cte(cte) = parsed.arena.node(cte_id) else {
        continue;
      };
      if !cte_is_data_modifying(parsed, cte_id) {
        def_li.push(cte.span.slice(text).to_owned());
        continue;
      }
      if !data_modifying_has_return(parsed, cte.query) {
        // Kept in the rewritten statement and executed by the normal plan.
        continue;
      }
      let Some(span) = data_modifying_span(parsed, cte.query) else {
        return Err(pg_error(
          SQLSTATE_FEATURE_NOT_SUPPORTED,
          "data-modifying CTE statement",
        ));
      };
      let query = span.slice(text);
      let standalone = if def_li.is_empty() {
        query.to_owned()
      } else {
        let mut sql = String::with_capacity(text.len());
        sql.push_str("WITH ");
        sql.push_str(&def_li.join(", "));
        sql.push(' ');
        sql.push_str(query);
        sql
      };
      self.reset_output();
      self
        .exec_planned(DispatchReq {
          sql: &standalone,
          budget,
          abort,
          max_row: None,
          param_li: param_li.clone(),
          result_fmt_li: &[],
        })
        .await?;
      let def = cte_values_def(
        cte.name.as_str(),
        CteOutput {
          col_name_li: &self.col_name_li,
          col_ty_li: &self.col_ty_li,
          buf: &self.out_flat_buf,
          span_li: &self.out_flat_span_li,
          row_cnt: self.out_flat_row_cnt,
          col_cnt: self.out_flat_col_cnt,
        },
      );
      self.reset_output();
      def_li.push(def.clone());
      replacement_li.push((cte.span.start() as usize, cte.span.end() as usize, def));
    }
    replacement_li.sort_by_key(|(start, ..)| *start);
    let rewritten = splice_replace(text, &replacement_li);
    self.reset_output();
    self
      .exec_planned(DispatchReq {
        sql: &rewritten,
        budget,
        abort,
        max_row,
        param_li,
        result_fmt_li,
      })
      .await
  }
}
/// Borrows the `WITH` clause of a statement that can carry one.
pub(super) fn stmt_with<'a>(stmt: &'a Stmt<'_>) -> Option<&'a WithClause> {
  match stmt {
    Stmt::Select(select) => select.with.as_ref(),
    Stmt::Insert(insert) => insert.with.as_ref(),
    Stmt::Update(update) => update.with.as_ref(),
    Stmt::Delete(delete) => delete.with.as_ref(),
    Stmt::Merge(merge) => merge.with.as_ref(),
    _ => None,
  }
}

/// Whether one data-modifying CTE exposes `RETURNING` output.
pub(super) fn cte_has_return(parsed: &Parsed<'_>, cte_id: NodeId) -> bool {
  let Node::Cte(cte) = parsed.arena.node(cte_id) else {
    return false;
  };
  cte_is_data_modifying(parsed, cte_id) && data_modifying_has_return(parsed, cte.query)
}

/// Whether one CTE body modifies data and returns rows.
pub(super) fn cte_is_data_modifying(parsed: &Parsed<'_>, cte_id: NodeId) -> bool {
  let Node::Cte(cte) = parsed.arena.node(cte_id) else {
    return false;
  };
  matches!(
    parsed.stmt(cte.query),
    Stmt::Insert(_) | Stmt::Update(_) | Stmt::Delete(_) | Stmt::Merge(_)
  )
}

/// Source span of a data-modifying statement body.
pub(super) fn data_modifying_span(parsed: &Parsed<'_>, stmt_id: StmtId) -> Option<Span> {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => Some(insert.span),
    Stmt::Update(update) => Some(update.span),
    Stmt::Delete(delete) => Some(delete.span),
    Stmt::Merge(merge) => Some(merge.span),
    _ => None,
  }
}

/// Whether a data-modifying statement returns rows to its CTE.
pub(super) fn data_modifying_has_return(parsed: &Parsed<'_>, stmt_id: StmtId) -> bool {
  match parsed.stmt(stmt_id) {
    Stmt::Insert(insert) => !parsed.arena.list_slice(insert.returning_li).is_empty(),
    Stmt::Update(update) => !parsed.arena.list_slice(update.returning_li).is_empty(),
    Stmt::Delete(delete) => !parsed.arena.list_slice(delete.returning_li).is_empty(),
    Stmt::Merge(merge) => !parsed.arena.list_slice(merge.returning_li).is_empty(),
    _ => false,
  }
}

/// Quotes one identifier for a synthesized `VALUES` CTE.
pub(super) fn quote_ident(name: &str) -> String {
  let mut out = String::with_capacity(name.len() + 2);
  out.push('"');
  for ch in name.chars() {
    if ch == '"' {
      out.push('"');
    }
    out.push(ch);
  }
  out.push('"');
  out
}

/// Renders one text-encoded cell as a typed SQL literal.
pub(super) fn typed_literal(text: &str, ty: SqlType) -> String {
  let escaped = text.replace('\'', "''");
  match ty {
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Cstring
    | SqlType::Unknown
    | SqlType::AnyArray
    | SqlType::Any
    | SqlType::AnyElement
    | SqlType::AnyNonArray => format!("'{escaped}'"),
    _ => format!("'{escaped}'::{}", ty.name()),
  }
}

/// Builds `name (cols) AS (VALUES ...)` from a materialized CTE result.
pub(super) fn cte_values_def(name: &str, out: CteOutput<'_>) -> String {
  let CteOutput {
    col_name_li,
    col_ty_li,
    buf,
    span_li,
    row_cnt,
    col_cnt,
  } = out;
  let mut def = String::with_capacity(64 + row_cnt * col_cnt * 8);
  def.push_str(name);
  if !col_name_li.is_empty() {
    def.push_str(" (");
    for (idx, col) in col_name_li.iter().enumerate() {
      if idx > 0 {
        def.push_str(", ");
      }
      let label = if col.is_empty() {
        "column"
      } else {
        col.as_str()
      };
      def.push_str(&quote_ident(label));
    }
    def.push(')');
  }
  def.push_str(" AS (");
  if row_cnt == 0 || col_cnt == 0 {
    def.push_str("SELECT ");
    for col in 0..col_cnt.max(1) {
      if col > 0 {
        def.push_str(", ");
      }
      if col_cnt == 0 {
        def.push_str("NULL");
      } else {
        let ty = col_ty_li.get(col).copied().unwrap_or(SqlType::Unknown);
        def.push_str("NULL::");
        def.push_str(ty.name());
      }
    }
    def.push_str(" WHERE false)");
    return def;
  }
  def.push_str("VALUES ");
  for row in 0..row_cnt {
    if row > 0 {
      def.push_str(", ");
    }
    def.push('(');
    for col in 0..col_cnt {
      if col > 0 {
        def.push_str(", ");
      }
      let (pos, len) = span_li[row * col_cnt + col];
      if pos == FLAT_NULL_START {
        def.push_str("NULL");
      } else {
        let start = pos as usize;
        let text = from_utf8(&buf[start..start + len as usize]).unwrap_or_default();
        let ty = col_ty_li.get(col).copied().unwrap_or(SqlType::Unknown);
        def.push_str(&typed_literal(text, ty));
      }
    }
    def.push(')');
  }
  def.push(')');
  def
}

/// Builds `name (cols) AS (SELECT NULL::type ... WHERE false)` for type probing.
pub(super) fn cte_type_def(name: &str, col_name_li: &[String], col_ty_li: &[SqlType]) -> String {
  let mut def = String::with_capacity(48 + col_ty_li.len() * 12);
  def.push_str(name);
  if !col_name_li.is_empty() {
    def.push_str(" (");
    for (idx, col) in col_name_li.iter().enumerate() {
      if idx > 0 {
        def.push_str(", ");
      }
      let label = if col.is_empty() {
        "column"
      } else {
        col.as_str()
      };
      def.push_str(&quote_ident(label));
    }
    def.push(')');
  }
  def.push_str(" AS (SELECT ");
  for (idx, ty) in col_ty_li.iter().enumerate() {
    if idx > 0 {
      def.push_str(", ");
    }
    def.push_str("NULL::");
    def.push_str(ty.name());
  }
  if col_ty_li.is_empty() {
    def.push_str("NULL");
  }
  def.push_str(" WHERE false)");
  def
}

/// Merges inferred parameter OIDs by position, keeping the first known type.
pub(super) fn merge_param_oid_into(dst: &mut Vec<u32>, src: &[u32]) {
  if dst.len() < src.len() {
    dst.resize(src.len(), 0);
  }
  for (slot, &oid) in src.iter().enumerate() {
    if dst[slot] == 0 {
      dst[slot] = oid;
    }
  }
}

/// Replaces non-overlapping byte spans, which must be sorted by start offset.
pub(super) fn splice_replace(text: &str, replacement_li: &[(usize, usize, String)]) -> String {
  let mut out = String::with_capacity(text.len());
  let mut cursor = 0;
  for (start, end, replacement) in replacement_li {
    if *start < cursor || *end > text.len() {
      continue;
    }
    out.push_str(&text[cursor..*start]);
    out.push_str(replacement);
    cursor = *end;
  }
  out.push_str(&text[cursor..]);
  out
}
