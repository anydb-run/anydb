async fn copy_payload(
  exec: &mut PhysExec<MockTiKvClient>,
  ctx: &mut ExecContext<PgDialect, NoSysViewProvider, MockTiKvClient>,
) -> Result<String, Box<dyn error::Error>> {
  let mut payload = String::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    for row in chunk.into_row_li() {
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
  rt.block_on(async {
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
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let payload = copy_payload(&mut exec, &mut ctx).await?;
    assert_eq!(payload, "\"a,b\",\"x\"\"y\",,\"line\nbreak\"\n");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_to_csv_distinguishes_null_from_the_null_token() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text, SqlType::Text],
      vec![vec![OwnedDatum::Null, text("NULL")]],
    )));
    let mut exec = PhysExec::CopyTo(Box::new(
      CopyToExec::new(input, CopyFormat::Csv).with_null_str("NULL"),
    ));
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let payload = copy_payload(&mut exec, &mut ctx).await?;
    assert_eq!(payload, "NULL,\"NULL\"\n");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn copy_to_accounts_the_formatted_chunk_against_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let input = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Text],
      vec![vec![text("a long payload")]],
    )));
    let mut exec = PhysExec::CopyTo(Box::new(CopyToExec::new(input, CopyFormat::Text)));
    let mut ctx = ExecContext::<PgDialect, NoSysViewProvider, MockTiKvClient>::new_in(TimeoutBudget::empty());
    ctx.work_mem = 1;
    let error = exec
      .next_chunk(&mut ctx)
      .await
      .expect_err("the formatted chunk exceeds work_mem");
    assert_eq!(error.sqlstate(), "22000");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
