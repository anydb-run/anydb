//! Trait-only contract conformance checks for `anydb_spi_sql`.

use anydb_spi_sql::{
  CaseFold, LogicalBatch, ReplSinkSpi, ReplSourceSpi, RoutineCall, RoutineCursorSpi,
  RoutineHostSpi, RoutineOut, SqlDialect, SqlErr, SqlParserSpi, StmtKind, TriggerEvent,
  TriggerHost, TriggerReplRole, TriggerRowCtx, TriggerTiming,
};
use anydb_spi_type::{CommitTs, SqlType, TableId};

fn check(cond: bool, msg: &str) -> Result<(), Box<str>> {
  if cond {
    Ok(())
  } else {
    Err(Box::from(msg))
  }
}

/// Verifies quoting, folding, null-empty semantics, aggregate typing, and error mapping on [`SqlDialect`].
pub fn check_sql_dialect<D: SqlDialect>() -> Result<(), Box<str>> {
  check(
    !D::default_search_path().is_empty(),
    "dialect default_search_path must be non-empty",
  )?;

  let mut buf = String::new();
  D::QUOTE_STYLE.write_ident("a\"`b", true, &mut buf);
  let quote = D::QUOTE_STYLE.quote_char();
  check(
    buf.starts_with(quote) && buf.ends_with(quote),
    "write_ident must wrap quoted identifier in QUOTE_STYLE delimiter",
  )?;

  buf.clear();
  D::fold_ident("AbC", false, &mut buf);
  let expected_fold = match D::UNQUOTED_FOLD {
    CaseFold::Lower => "abc",
    CaseFold::Upper => "ABC",
    CaseFold::Preserve => "AbC",
  };
  check(
    buf == expected_fold,
    "fold_ident did not match UNQUOTED_FOLD policy",
  )?;

  buf.clear();
  D::fold_ident("AbC", true, &mut buf);
  check(buf == "AbC", "quoted fold_ident must preserve caller case")?;

  check(
    D::is_empty_str_null("") == D::EMPTY_STR_IS_NULL,
    "is_empty_str_null('') must match EMPTY_STR_IS_NULL",
  )?;
  check(
    !D::is_empty_str_null("x"),
    "non-empty string must never be treated as null",
  )?;
  check(
    D::agg_result_type("count", SqlType::Int4, 0) == SqlType::Int8,
    "count aggregate result type must be Int8",
  )?;

  let diag = D::map_error(&SqlErr::syntax("bad", Some(0)));
  check(
    diag.sqlstate.iter().all(u8::is_ascii_alphanumeric),
    "mapped dialect SQLSTATE must be 5 ASCII alphanumeric bytes",
  )?;
  Ok(())
}

/// Verifies statement classification, splitting, single-statement guards, and AST parsing on [`SqlParserSpi`].
pub fn check_sql_parser<P: SqlParserSpi>(parser: &P) -> Result<(), Box<str>> {
  check(
    parser.classify("SELECT 1") == StmtKind::Select,
    "classify('SELECT 1') must yield StmtKind::Select",
  )?;

  let single = parser
    .parse_one("SELECT 1")
    .map_err(|err| Box::<str>::from(format!("parse_one failed: {err}")))?;
  check(
    single.kind == StmtKind::Select,
    "parse_one('SELECT 1') must yield StmtKind::Select",
  )?;
  check(
    parser.parse_one("SELECT 1; SELECT 2").is_err(),
    "parse_one must reject multi-statement input",
  )?;
  check(
    parser.parse_one("   ").is_err(),
    "parse_one must reject blank input",
  )?;

  let pair_li = parser
    .parse("SELECT 'a;b'; SELECT 2")
    .map_err(|err| Box::<str>::from(format!("parse quoted semicolon batch failed: {err}")))?;
  check(
    pair_li.len() == 2,
    "parse must split on unquoted semicolons only",
  )?;

  let ast_li = parser
    .parse_ast("SELECT 1")
    .map_err(|err| Box::<str>::from(format!("parse_ast failed: {err}")))?;
  check(
    ast_li.len() == 1,
    "parse_ast('SELECT 1') must yield exactly one AST node",
  )?;
  Ok(())
}

/// Verifies lookup, scalar invocation, cursor streaming, and nested SQL execution on [`RoutineHostSpi`].
pub async fn check_routine_host<H>(
  host: &mut H,
  scalar_call: &RoutineCall,
  expected_out: &RoutineOut,
  set_call: Option<&RoutineCall>,
) -> Result<(), Box<str>>
where
  H: RoutineHostSpi,
{
  check(
    host.has_routine(scalar_call.schema.as_deref(), &scalar_call.name),
    "has_routine must report registered routine",
  )?;
  check(
    !host.has_routine(None, "__missing_conformance_routine__"),
    "has_routine must return false for missing routine",
  )?;

  let actual = host
    .invoke(scalar_call)
    .await
    .map_err(|err| Box::<str>::from(format!("routine invoke failed: {err}")))?;
  check(
    actual == *expected_out,
    "routine invoke output did not match expected value",
  )?;

  let missing_call = RoutineCall::scalar(
    None,
    "__missing_conformance_routine__",
    Vec::new(),
    Vec::new(),
    SqlType::Void,
  );
  let missing_res = host.invoke(&missing_call).await;
  check(
    matches!(missing_res, Err(SqlErr::RoutineNotFound(_))),
    "invoking missing routine must return RoutineNotFound",
  )?;

  if let Some(cur_call) = set_call {
    let mut cursor = host
      .open_cursor(cur_call)
      .await
      .map_err(|err| Box::<str>::from(format!("open_cursor failed: {err}")))?;
    check(
      !cursor.col_type_li().is_empty(),
      "cursor col_type_li must be non-empty",
    )?;
    while cursor
      .next_row()
      .await
      .map_err(|err| Box::<str>::from(format!("cursor next_row failed: {err}")))?
      .is_some()
    {}
    cursor
      .close()
      .await
      .map_err(|err| Box::<str>::from(format!("cursor close failed: {err}")))?;
  }

  host
    .exec_sql("SELECT 1", &[])
    .await
    .map_err(|err| Box::<str>::from(format!("exec_sql failed: {err}")))?;
  Ok(())
}

/// Verifies `WHEN` evaluation, recursion depth guard, row/stmt dispatch, and checkpoint on [`TriggerHost`].
pub async fn check_trigger_host<H>(host: &mut H, table_id: TableId) -> Result<(), Box<str>>
where
  H: TriggerHost,
{
  let limit = host.max_depth();
  check(limit > 0, "trigger max_depth must be positive")?;
  check(
    host
      .eval_when("true", None, None)
      .await
      .map_err(|err| Box::<str>::from(format!("eval_when('true') failed: {err}")))?,
    "eval_when('true') must return true",
  )?;
  check(
    !host
      .eval_when("false", None, None)
      .await
      .map_err(|err| Box::<str>::from(format!("eval_when('false') failed: {err}")))?,
    "eval_when('false') must return false",
  )?;

  let over_ctx = TriggerRowCtx::new(
    table_id,
    "conformance_over_depth",
    TriggerTiming::Before,
    TriggerEvent::Insert,
    TriggerReplRole::Origin,
  )
  .with_depth(limit);
  let over_res = host.invoke_row(&over_ctx).await;
  check(
    matches!(over_res, Err(SqlErr::TriggerDepth { .. })),
    "invoke_row at max_depth must return SqlErr::TriggerDepth",
  )?;

  let ok_ctx = TriggerRowCtx::new(
    table_id,
    "conformance_row",
    TriggerTiming::After,
    TriggerEvent::Insert,
    TriggerReplRole::Origin,
  );
  host
    .invoke_row(&ok_ctx)
    .await
    .map_err(|err| Box::<str>::from(format!("invoke_row failed: {err}")))?;
  host
    .invoke_stmt(
      table_id,
      "conformance_stmt",
      TriggerTiming::After,
      TriggerEvent::Insert,
      TriggerReplRole::Origin,
    )
    .await
    .map_err(|err| Box::<str>::from(format!("invoke_stmt failed: {err}")))?;
  host
    .checkpoint()
    .await
    .map_err(|err| Box::<str>::from(format!("checkpoint failed: {err}")))?;
  Ok(())
}

/// Verifies anti-loop replica tagging and monotonic checkpoint advancement on [`ReplSourceSpi`].
pub async fn check_repl_source<'b, S>(
  source: &mut S,
  batch: &'b S::Batch<'b>,
  expected_min_cp: S::Checkpoint,
) -> Result<(), Box<str>>
where
  S: ReplSourceSpi,
  S::Checkpoint: PartialOrd,
{
  let tag = source.txn_source_tag().get();
  check((1..=15).contains(&tag), "txn_source_tag must be in 1..=15")?;

  let before = source.checkpoint();
  let after = source
    .apply_batch(batch)
    .await
    .map_err(|err| Box::<str>::from(format!("apply_batch failed: {err}")))?;
  check(after >= before, "checkpoint must not move backwards")?;
  check(
    source.checkpoint() == after,
    "checkpoint() must match value returned by apply_batch",
  )?;
  check(
    after >= expected_min_cp,
    "checkpoint did not advance to expected watermark",
  )?;
  Ok(())
}

/// Verifies batch encoding and monotonic watermark acknowledgement on [`ReplSinkSpi`].
pub async fn check_repl_sink<K>(sink: &mut K, batch: &LogicalBatch<'_>) -> Result<(), Box<str>>
where
  K: ReplSinkSpi,
{
  let has_frame = sink
    .encode_batch(batch)
    .await
    .map_err(|err| Box::<str>::from(format!("encode_batch failed: {err}")))?
    .is_some();
  check(
    has_frame,
    "encode_batch on non-empty local batch must return Some",
  )?;
  sink
    .ack_watermark(batch.resolved_ts)
    .await
    .map_err(|err| Box::<str>::from(format!("ack_watermark failed: {err}")))?;
  let physical_ms = batch.resolved_ts.get().physical_ms;
  if physical_ms > 0 {
    let earlier = CommitTs::from_part(physical_ms - 1, 0);
    check(
      sink.ack_watermark(earlier).await.is_err(),
      "ack_watermark must reject backwards watermark",
    )?;
  }
  Ok(())
}
