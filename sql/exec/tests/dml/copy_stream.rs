async fn copy_payload(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> Result<String, Box<dyn error::Error>> {
  let mut payload = String::new();
  while let Some(chunk) = pull(exec, ctx).await? {
    for row in chunk.row_iter().collect::<Vec<_>>() {
      if let Some(OwnedDatum::Text(text)) = row.first() {
        payload.push_str(text.as_str());
      }
    }
  }
  Ok(payload)
}

#[test]
fn copy_to_csv_quotes_delimiters_newlines_and_nulls() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Text, SqlType::Text, SqlType::Text],
      vec![vec![
        text("a,b"),
        text("x\"y"),
        OwnedDatum::Null,
        text("line\nbreak"),
      ]],
    )));
    let mut exec = PhysExec::CopyTo(Box::new(CopyToExec::new(input, CopyFormat::Csv)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let payload = copy_payload(&mut exec, &mut ctx).await?;
    assert_eq!(payload, "\"a,b\",\"x\"\"y\",,\"line\nbreak\"\n");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_to_csv_distinguishes_null_from_the_null_token() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Text],
      vec![vec![OwnedDatum::Null, text("NULL")]],
    )));
    let mut config = CopyConfig::new(CopyFormat::Csv);
    config.null_str = "NULL".into();
    let mut exec = PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, CopyFormat::Csv).with_config(config),
    ));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let payload = copy_payload(&mut exec, &mut ctx).await?;
    assert_eq!(payload, "NULL,\"NULL\"\n");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn copy_to_accounts_the_formatted_chunk_against_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text],
      vec![vec![text("a long payload")]],
    )));
    let mut exec = PhysExec::CopyTo(Box::new(CopyToExec::new(input, CopyFormat::Text)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    ctx.work_mem = 1;
    let error = pull(&mut exec, &mut ctx)
      .await
      .expect_err("the formatted chunk exceeds work_mem");
    assert_eq!(error.sqlstate(), "53200");
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

include!("r6s5_batch.rs");
include!("r6s5_edge.rs");

#[test]
fn copy_from_accepts_special_numeric_and_rejects_nonfinite_money() -> TestResult {
  let row_li = vec![
    vec![OwnedDatum::Numeric(SqlDecimal::NaN)],
    vec![OwnedDatum::Numeric(SqlDecimal::Infinity)],
    vec![OwnedDatum::Numeric(SqlDecimal::NegInfinity)],
  ];
  let payload = copy_to_text(&row_li, '\t');
  let parsed = parse_copy(payload.as_bytes(), CopyFormat::Text, &[SqlType::Numeric])?;
  assert_eq!(parsed, row_li);
  for token in ["NaN", "Infinity", "-Infinity"] {
    let err = parse_copy(
      format!("{token}\n").as_bytes(),
      CopyFormat::Text,
      &[SqlType::Money],
    )
    .expect_err("Money must reject non-finite values");
    assert_eq!(err.sqlstate(), "22000");
  }
  Ok(())
}
