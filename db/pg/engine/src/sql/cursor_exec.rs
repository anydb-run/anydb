//! `DECLARE` / `FETCH` / `MOVE` / `CLOSE` cursor statements.

use anydb_kv::KvClient;

use super::{prelude::*, *};

impl<B: KvClient> EmbedSqlSession<B> {
  /// Materializes `DECLARE ... CURSOR FOR <query>` into the statement output.
  pub(super) async fn exec_declare(
    &mut self,
    text: &str,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> PgResult<()> {
    let (name, query) = parse_declare(text)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "syntax error in DECLARE CURSOR"))?;
    if find_keyword(text, "WITH HOLD", 0).is_some() {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "holdable cursors are not supported",
      ));
    }
    if self.txn.state != TransactionStatus::InTransaction {
      return Err(pg_error(
        SQLSTATE_NO_ACTIVE_SQL_TRANSACTION,
        "DECLARE CURSOR can only be used in transaction blocks",
      ));
    }
    if self.plan.cursor.contains_key(&name) {
      return Err(pg_error(
        SQLSTATE_DUPLICATE_CURSOR,
        format!("cursor \"{name}\" already exists"),
      ));
    }
    self
      .exec_planned(DispatchReq {
        sql: query,
        budget,
        abort,
        max_row: None,
        param_li: Vec::new(),
        result_fmt_li: &[],
      })
      .await?;
    let col_cnt = self.output.out_flat_col_cnt;
    let cell_li = self
      .output
      .out_flat_span_li
      .iter()
      .map(|&(pos, len)| {
        (pos != FLAT_NULL_START).then(|| {
          let start = pos as usize;
          self.output.out_flat_buf[start..start + len as usize].to_vec()
        })
      })
      .collect();
    let cursor = SqlCursor {
      col_name_li: take(&mut self.output.col_name_li),
      col_ty_li: take(&mut self.output.col_ty_li),
      col_tymod_li: take(&mut self.output.col_tymod_li),
      cell_li,
      col_cnt,
      row_cnt: self.output.out_flat_row_cnt,
      pos: 0,
    };
    // The query result belongs to the cursor, not to the DECLARE response.
    self.reset_output();
    self.plan.cursor.insert(name, cursor);
    self.output.out_tag = String::from("DECLARE CURSOR");
    Ok(())
  }

  /// Serves `FETCH` (or `MOVE`) from one materialized cursor.
  pub(super) fn exec_fetch(&mut self, text: &str, move_only: bool) -> PgResult<()> {
    let (name, dir) = parse_fetch(text)
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "syntax error in FETCH"))?;
    let (col_name_li, col_ty_li, col_tymod_li, row_li, taken) = {
      let Some(cursor) = self.plan.cursor.get_mut(&name) else {
        return Err(pg_error(
          SQLSTATE_INVALID_CURSOR_NAME,
          format!("cursor \"{name}\" does not exist"),
        ));
      };
      let (start, end) = cursor.range_of(dir);
      let row_li = if move_only || cursor.col_cnt == 0 {
        Vec::new()
      } else {
        (start..end)
          .map(|row| {
            let base = row * cursor.col_cnt;
            cursor.cell_li[base..base + cursor.col_cnt].to_vec()
          })
          .collect()
      };
      (
        cursor.col_name_li.clone(),
        cursor.col_ty_li.clone(),
        cursor.col_tymod_li.clone(),
        row_li,
        end - start,
      )
    };
    if !move_only {
      self.output.col_name_li = col_name_li;
      self.output.col_ty_li = col_ty_li;
      self.output.col_tymod_li = col_tymod_li;
      self.output.col_fmt_li = vec![FormatCode::Text; self.output.col_ty_li.len()];
      self.output.out_row_li = row_li;
    }
    let verb = if move_only { "MOVE" } else { "FETCH" };
    self.output.out_tag = format!("{verb} {taken}");
    Ok(())
  }

  /// Closes one cursor or every cursor of the session.
  pub(super) fn exec_close(&mut self, text: &str) -> PgResult<()> {
    let rest = text
      .get("CLOSE".len()..)
      .unwrap_or_default()
      .trim()
      .trim_end_matches(';')
      .trim();
    if rest.eq_ignore_ascii_case("ALL") {
      self.plan.cursor.clear();
    } else {
      let name = clean_ident(rest);
      if self.plan.cursor.remove(&name).is_none() {
        return Err(pg_error(
          SQLSTATE_INVALID_CURSOR_NAME,
          format!("cursor \"{name}\" does not exist"),
        ));
      }
    }
    self.output.out_tag = String::from("CLOSE CURSOR");
    Ok(())
  }
}
/// Splits `DECLARE <name> ... CURSOR ... FOR <query>` into name and query.
pub(super) fn parse_declare(text: &str) -> Option<(String, &str)> {
  let cursor_pos = find_keyword(text, "CURSOR", 0)?;
  let head = text.get("DECLARE".len()..cursor_pos)?.trim();
  let name = clean_ident(head.split_whitespace().next()?);
  let for_pos = find_keyword(text, "FOR", cursor_pos + "CURSOR".len())?;
  let query = text.get(for_pos + "FOR".len()..)?.trim();
  (!name.is_empty() && !query.is_empty()).then_some((name, query))
}

/// Splits `FETCH [direction] FROM <name>` into name and direction.
pub(super) fn parse_fetch(text: &str) -> Option<(String, FetchDir)> {
  let rest = text
    .get("FETCH".len()..)?
    .trim()
    .trim_end_matches(';')
    .trim();
  let from_pos = find_keyword(rest, "FROM", 0).or_else(|| find_keyword(rest, "IN", 0))?;
  let tail = rest.get(from_pos..)?.trim_start();
  let name = clean_ident(tail.split_whitespace().nth(1)?);
  let part_li: Vec<&str> = rest.get(..from_pos)?.split_whitespace().collect();
  let dir = match part_li.as_slice() {
    [] => FetchDir::Next,
    [dir] if dir.eq_ignore_ascii_case("next") => FetchDir::Next,
    [dir] if dir.eq_ignore_ascii_case("prior") => FetchDir::Prior,
    [dir] if dir.eq_ignore_ascii_case("first") => FetchDir::First,
    [dir] if dir.eq_ignore_ascii_case("last") => FetchDir::Last,
    [dir] if dir.eq_ignore_ascii_case("all") => FetchDir::All,
    [dir] if dir.eq_ignore_ascii_case("forward") => FetchDir::Forward(None),
    [dir] if dir.eq_ignore_ascii_case("backward") => FetchDir::Backward(None),
    [dir, arg] if dir.eq_ignore_ascii_case("forward") => {
      if arg.eq_ignore_ascii_case("all") {
        FetchDir::All
      } else {
        FetchDir::Forward(Some(arg.parse().ok()?))
      }
    }
    [dir, arg] if dir.eq_ignore_ascii_case("backward") => {
      if arg.eq_ignore_ascii_case("all") {
        FetchDir::Backward(Some(usize::MAX))
      } else {
        FetchDir::Backward(Some(arg.parse().ok()?))
      }
    }
    [count] => {
      let count: i64 = count.parse().ok()?;
      if count >= 0 {
        FetchDir::Forward(Some(usize::try_from(count).ok()?))
      } else {
        FetchDir::Backward(Some(usize::try_from(-count).ok()?))
      }
    }
    _ => return None,
  };
  (!name.is_empty()).then_some((name, dir))
}
