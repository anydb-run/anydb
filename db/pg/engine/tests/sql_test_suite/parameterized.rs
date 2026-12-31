use super::*;

#[test]
fn extended_param_inference_and_dml_text_literal_coercion_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    run_sql(
      &mut session,
      "CREATE TABLE tpcc_ts (k VARCHAR(32) PRIMARY KEY, ts TIMESTAMP, note TEXT)",
      budget,
    )
    .await?;

    sql(
      session
        .parse("ins_stmt", "INSERT INTO tpcc_ts (k, ts) VALUES ($1, $2)", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("ins_stmt").await)?;
    let (ins_oid_li, ins_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      ins_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Timestamp)]
    );
    assert!(ins_col_li.is_empty());

    sql(
      session
        .parse("sel_stmt", "SELECT k, ts FROM tpcc_ts WHERE k = $1 LIMIT $2", &[], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    let desc = sql(session.describe_stmt("sel_stmt").await)?;
    let (sel_oid_li, sel_col_li) = (desc.param_oid_li, desc.field_li);
    assert_eq!(
      sel_oid_li,
      vec![OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)]
    );
    assert_eq!(sel_col_li.len(), 2);

    run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts, note) VALUES ('a', '2026-01-02 03:04:05', 'x'), ('b', NULL, '2026-01-03 04:05:06')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "UPDATE tpcc_ts SET ts = '2026-01-04 05:06:07' WHERE k = 'b'",
      budget,
    )
    .await?;

    let check = run_sql(
      &mut session,
      "SELECT k, ts::text FROM tpcc_ts ORDER BY k",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(batch)) = check.first() else {
      return Err("expected RowSet".into());
    };
    assert_eq!(batch.row_li.len(), 2);

    // Typed non-literal text columns in `INSERT ... SELECT` must still respect assignment rules.
    let typed_select = run_sql(
      &mut session,
      "INSERT INTO tpcc_ts (k, ts) SELECT k, note FROM tpcc_ts WHERE k = 'a'",
      budget,
    )
    .await;
    assert!(typed_select.is_err());

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn parameterized_pk_point_get_range_limit_and_batch_values_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();

    run_sql(
      &mut session,
      "CREATE TABLE kv_users (k VARCHAR(64) PRIMARY KEY, v VARCHAR(64))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO kv_users (k, v) VALUES \
       ('user0001', 'a'), ('user0002', 'b'), ('user0003', 'c'), ('user0004', 'd'), ('user0005', 'e')",
      budget,
    )
    .await?;

    sql(
      session
        .parse("pk_sel", "SELECT k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sel", stmt: "pk_sel", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let sel_out = sql(session.execute_portal("p_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(batch) = sel_out else {
      return Err("expected RowSet from point select".into());
    };
    assert_eq!(batch.row_li.len(), 1);
    assert_eq!(batch.row_li[0][0], Some(b"user0003".as_slice()));
    assert_eq!(batch.row_li[0][1], Some(b"c".as_slice()));

    sql(
      session
        .parse("pk_sys_sel", "SELECT tableoid, xmin, k, v FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_sys_sel", stmt: "pk_sys_sel", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text, FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let sys_out = sql(session.execute_portal("p_sys_sel", 0, budget, &token).await)?;
    let ExecOutput::RowSet(sys_batch) = sys_out else {
      return Err("expected RowSet from system-col point select".into());
    };
    assert_eq!(sys_batch.row_li.len(), 1);
    let tableoid = sys_batch.row_li[0][0]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u32>().ok())
      .unwrap_or(0);
    let xmin = sys_batch.row_li[0][1]
      .and_then(|raw| from_utf8(raw).ok())
      .and_then(|s| s.parse::<u64>().ok())
      .unwrap_or(0);
    assert!(tableoid > 0, "expected positive tableoid");
    assert!(xmin > 0, "expected positive xmin");
    assert_eq!(sys_batch.row_li[0][2], Some(b"user0003".as_slice()));

    sql(
      session
        .parse("pk_upd", "UPDATE kv_users SET v = $1 WHERE k = $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_upd", stmt: "pk_upd", param_format_li: &[FormatCode::Text, FormatCode::Text], param_val_li: &[Some(b"c2".as_slice()), Some(b"user0003".as_slice())], result_format_li: &[] })
        .await,
    )?;
    let upd_out = sql(session.execute_portal("p_upd", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = upd_out else {
      return Err("expected Command from update".into());
    };
    assert_eq!(cmd_tag, "UPDATE 1");

    sql(
      session
        .parse("pk_rng", "SELECT k, v FROM kv_users WHERE k >= $1 LIMIT $2", &[OidMap::oid(SqlType::Varchar), OidMap::oid(SqlType::Int8)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_rng", stmt: "pk_rng", param_format_li: &[FormatCode::Text, FormatCode::Text], param_val_li: &[Some(b"user0003".as_slice()), Some(b"2".as_slice())], result_format_li: &[FormatCode::Text, FormatCode::Text] })
        .await,
    )?;
    let rng_out = sql(session.execute_portal("p_rng", 0, budget, &token).await)?;
    let ExecOutput::RowSet(rng_batch) = rng_out else {
      return Err("expected RowSet from range limit".into());
    };
    assert_eq!(rng_batch.row_li.len(), 2);
    assert_eq!(
      rng_batch.row_li[0][0],
      Some(b"user0003".as_slice())
    );
    assert_eq!(rng_batch.row_li[0][1], Some(b"c2".as_slice()));

    sql(
      session
        .parse("pk_del", "DELETE FROM kv_users WHERE k = $1", &[OidMap::oid(SqlType::Varchar)], TimeoutBudget::empty(), &AbortSource::new().token())
        .await,
    )?;
    sql(
      session
        .bind(BindReq { portal: "p_del", stmt: "pk_del", param_format_li: &[FormatCode::Text], param_val_li: &[Some(b"user0004".as_slice())], result_format_li: &[] })
        .await,
    )?;
    let del_out = sql(session.execute_portal("p_del", 0, budget, &token).await)?;
    let ExecOutput::Command { cmd_tag } = del_out else {
      return Err("expected Command from delete".into());
    };
    assert_eq!(cmd_tag, "DELETE 1");

    // Composite PK point lookup, update and delete.
    run_sql(
      &mut session,
      "CREATE TABLE comp_pt (a int4, b varchar(16), v text, PRIMARY KEY (a, b))",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO comp_pt VALUES (1, 'k1', 'one'), (1, 'k2', 'two')",
      budget,
    )
    .await?;
    let cp_sel = run_sql(
      &mut session,
      "SELECT v FROM comp_pt WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    let Some(ExecOutput::RowSet(cp_batch)) = cp_sel.first() else {
      return Err("expected RowSet from composite point select".into());
    };
    assert_eq!(cp_batch.row_li[0][0], Some(b"two".as_slice()));
    run_sql(
      &mut session,
      "UPDATE comp_pt SET v = 'two_new' WHERE a = 1 AND b = 'k2'",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "DELETE FROM comp_pt WHERE a = 1 AND b = 'k1'",
      budget,
    )
    .await?;
    let cp_after = run_sql(&mut session, "SELECT a, b, v FROM comp_pt", budget).await?;
    let Some(ExecOutput::RowSet(cp_after_batch)) = cp_after.first() else {
      return Err("expected RowSet after composite DML".into());
    };
    assert_eq!(cp_after_batch.row_li.len(), 1);
    assert_eq!(
      cp_after_batch.row_li[0][2],
      Some(b"two_new".as_slice())
    );

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn extended_declared_param_type_selects_matching_overload_and_zero_oid_infers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();

    run_sql(
      &mut session,
      "CREATE TABLE ov_param (k bigint PRIMARY KEY, v text)",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "INSERT INTO ov_param (k, v) VALUES (1, 'one'), (2, 'two')",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE FUNCTION ov_pick(x bigint) RETURNS text LANGUAGE sql AS 'SELECT ''bigint''::text'",
      budget,
    )
    .await?;
    run_sql(
      &mut session,
      "CREATE FUNCTION ov_pick(x text) RETURNS text LANGUAGE sql AS 'SELECT ''text''::text'",
      budget,
    )
    .await?;

    // A declared `Oid(20)` must bind the `bigint` overload even when the
    // client sends the value in text format.
    sql(
      session
        .parse(
          "ov_int8",
          "SELECT ov_pick($1)",
          &[Oid::new(20)],
          budget,
          &token,
        )
        .await,
    )?;
    let desc = sql(session.describe_stmt("ov_int8").await)?;
    assert_eq!(desc.param_oid_li, vec![OidMap::oid(SqlType::Int8)]);
    sql(
      session
        .bind(BindReq {
          portal: "p_ov_int8",
          stmt: "ov_int8",
          param_format_li: &[FormatCode::Text],
          param_val_li: &[Some(b"7".as_slice())],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let out = sql(session.execute_portal("p_ov_int8", 0, budget, &token).await)?;
    let ExecOutput::RowSet(batch) = out else {
      return Err("expected RowSet from typed overload call".into());
    };
    assert_eq!(batch.row_li[0][0], Some(b"bigint".as_slice()));

    // An unspecified `Oid(0)` still infers its type from the compared column.
    sql(
      session
        .parse(
          "ov_zero",
          "SELECT v FROM ov_param WHERE k = $1",
          &[Oid::new(0)],
          budget,
          &token,
        )
        .await,
    )?;
    let desc = sql(session.describe_stmt("ov_zero").await)?;
    assert_eq!(desc.param_oid_li, vec![OidMap::oid(SqlType::Int8)]);
    sql(
      session
        .bind(BindReq {
          portal: "p_ov_zero",
          stmt: "ov_zero",
          param_format_li: &[FormatCode::Text],
          param_val_li: &[Some(b"2".as_slice())],
          result_format_li: &[FormatCode::Text],
        })
        .await,
    )?;
    let out = sql(session.execute_portal("p_ov_zero", 0, budget, &token).await)?;
    let ExecOutput::RowSet(batch) = out else {
      return Err("expected RowSet from zero-OID parameter query".into());
    };
    assert_eq!(batch.row_li[0][0], Some(b"two".as_slice()));

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn declared_int4_text_parameter_decode_failures_are_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let int4_oid = OidMap::oid(SqlType::Int4);
    let text_fmt = [FormatCode::Text];
    let bin_fmt = [FormatCode::Binary];

    sql(
      session
        .parse("decl_int4", "SELECT $1", &[int4_oid], budget, &token)
        .await,
    )?;
    let desc = sql(session.describe_stmt("decl_int4").await)?;
    assert_eq!(desc.param_oid_li, vec![int4_oid]);
    assert_eq!(desc.field_li[0].type_oid, int4_oid);

    // Malformed text must fail before the operator sees a differently typed value.
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_text_bad",
          stmt: "decl_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"abc".as_slice())],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let malformed = session
      .execute_portal("p_text_bad", 0, budget, &token)
      .await
      .expect_err("malformed int4 text parameter must fail");
    assert_eq!(malformed.sqlstate, "22P02");
    assert!(
      malformed.message.contains("invalid input syntax"),
      "{}",
      malformed.message
    );
    sql(session.sync(true).await)?;
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    // Out-of-range text must report the numeric range error before execution.
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_text_range",
          stmt: "decl_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"2147483648".as_slice())],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let out_of_range = session
      .execute_portal("p_text_range", 0, budget, &token)
      .await
      .expect_err("out-of-range int4 text parameter must fail");
    assert_eq!(out_of_range.sqlstate, "22003");
    assert!(
      out_of_range.message.contains("out of range"),
      "{}",
      out_of_range.message
    );
    sql(session.sync(true).await)?;
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    // A valid text parameter keeps its int4 type, proven by binary output.
    let expected = 42_i32.to_be_bytes();
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_text_ok",
          stmt: "decl_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"42".as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    {
      let out = sql(session.execute_portal("p_text_ok", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from valid int4 text parameter".into());
      };
      assert_eq!(batch.row_li[0][0], Some(expected.as_slice()));
    }
    sql(session.sync(true).await)?;

    // NULL parameters bypass text decoding.
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_text_null",
          stmt: "decl_int4",
          param_format_li: &text_fmt,
          param_val_li: &[None],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    {
      let out = sql(
        session
          .execute_portal("p_text_null", 0, budget, &token)
          .await,
      )?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from null parameter".into());
      };
      assert_eq!(batch.row_li[0][0], None);
    }
    sql(session.sync(true).await)?;

    // Valid binary parameters still decode, and invalid lengths keep 22023.
    let binary = 7_i32.to_be_bytes();
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_bin_ok",
          stmt: "decl_int4",
          param_format_li: &bin_fmt,
          param_val_li: &[Some(binary.as_slice())],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    {
      let out = sql(session.execute_portal("p_bin_ok", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from binary int4 parameter".into());
      };
      assert_eq!(batch.row_li[0][0], Some(b"7".as_slice()));
    }
    sql(session.sync(true).await)?;

    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_bin_bad",
          stmt: "decl_int4",
          param_format_li: &bin_fmt,
          param_val_li: &[Some([1_u8, 2_u8].as_slice())],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let short_binary = session
      .execute_portal("p_bin_bad", 0, budget, &token)
      .await
      .expect_err("short binary int4 parameter must fail");
    assert_eq!(short_binary.sqlstate, "22023");
    sql(session.sync(true).await)?;

    // The session remains reusable after failed portals and Sync.
    sql(
      session
        .parse(
          "infer_int4",
          "SELECT $1::int4",
          &[Oid::new(0)],
          budget,
          &token,
        )
        .await,
    )?;
    let inferred = sql(session.describe_stmt("infer_int4").await)?;
    assert_eq!(inferred.param_oid_li, vec![int4_oid]);
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_infer_bad",
          stmt: "infer_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"abc".as_slice())],
          result_format_li: &text_fmt,
        })
        .await,
    )?;
    let inferred_err = session
      .execute_portal("p_infer_bad", 0, budget, &token)
      .await
      .expect_err("inferred int4 text parameter must fail");
    assert_eq!(inferred_err.sqlstate, "22P02");
    sql(session.sync(true).await)?;
    let reused = sql(session.execute_simple("SELECT 1", budget, &token).await)?;
    assert!(matches!(reused.as_slice(), [ExecOutput::RowSet(_)]));

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn declared_int4_text_param_failures_on_planless_portal_dispatch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let (_engine, mut session) = new_session().await?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let token = abort.token();
    let int4_oid = OidMap::oid(SqlType::Int4);
    let text_fmt = [FormatCode::Text];
    let bin_fmt = [FormatCode::Binary];

    run_sql(&mut session, "CREATE TABLE la5_06_call_log (v int)", budget).await?;
    run_sql(
      &mut session,
      "CREATE PROCEDURE la5_06_echo(INOUT x int) LANGUAGE plpgsql AS $$ BEGIN INSERT INTO la5_06_call_log VALUES (x); x := x; END $$",
      budget,
    )
    .await?;

    // A `CALL` cannot be planned by the binder, so its portal executes through
    // the slow dispatch path that decodes parameters from their declared OIDs
    // alone instead of a cached plan.
    sql(
      session
        .parse("echo_int4", "CALL la5_06_echo($1)", &[int4_oid], budget, &token)
        .await,
    )?;

    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_bad",
          stmt: "echo_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"abc".as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    let malformed = session
      .execute_portal("p_echo_bad", 0, budget, &token)
      .await
      .expect_err("malformed int4 text must fail before the procedure runs");
    assert_eq!(malformed.sqlstate, "22P02");
    assert!(
      malformed.message.contains("invalid input syntax"),
      "{}",
      malformed.message
    );
    sql(session.sync(true).await)?;
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_range",
          stmt: "echo_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"2147483648".as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    let out_of_range = session
      .execute_portal("p_echo_range", 0, budget, &token)
      .await
      .expect_err("out-of-range int4 text must fail before the procedure runs");
    assert_eq!(out_of_range.sqlstate, "22003");
    assert!(
      out_of_range.message.contains("out of range"),
      "{}",
      out_of_range.message
    );
    sql(session.sync(true).await)?;
    sql(session.execute_simple("SELECT 1", budget, &token).await)?;

    // Neither rejected value reached the procedure body.
    let log_before = run_sql(&mut session, "SELECT count(*) FROM la5_06_call_log", budget).await?;
    let Some(ExecOutput::RowSet(before_batch)) = log_before.first() else {
      return Err("expected RowSet for call log count".into());
    };
    assert_eq!(before_batch.row_li[0][0], Some(b"0".as_slice()));

    // A valid text parameter keeps its int4 type, proven by binary output.
    let expected = 42_i32.to_be_bytes();
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_ok",
          stmt: "echo_int4",
          param_format_li: &text_fmt,
          param_val_li: &[Some(b"42".as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    {
      let out = sql(session.execute_portal("p_echo_ok", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from planless valid int4 text parameter".into());
      };
      assert_eq!(batch.row_li[0][0], Some(expected.as_slice()));
    }
    sql(session.sync(true).await)?;

    // NULL parameters bypass text decoding on the planless path as well.
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_null",
          stmt: "echo_int4",
          param_format_li: &text_fmt,
          param_val_li: &[None],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    {
      let out = sql(session.execute_portal("p_echo_null", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from planless null parameter".into());
      };
      assert_eq!(batch.row_li[0][0], None);
    }
    sql(session.sync(true).await)?;

    // Valid binary parameters still decode, and short payloads keep 22023.
    let binary = 7_i32.to_be_bytes();
    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_bin_ok",
          stmt: "echo_int4",
          param_format_li: &bin_fmt,
          param_val_li: &[Some(binary.as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    {
      let out = sql(session.execute_portal("p_echo_bin_ok", 0, budget, &token).await)?;
      let ExecOutput::RowSet(batch) = out else {
        return Err("expected RowSet from planless binary int4 parameter".into());
      };
      assert_eq!(batch.row_li[0][0], Some(binary.as_slice()));
    }
    sql(session.sync(true).await)?;

    sql(session.begin_simple_batch(budget, &token).await)?;
    sql(
      session
        .bind(BindReq {
          portal: "p_echo_bin_bad",
          stmt: "echo_int4",
          param_format_li: &bin_fmt,
          param_val_li: &[Some([1_u8, 2_u8].as_slice())],
          result_format_li: &bin_fmt,
        })
        .await,
    )?;
    let short_binary = session
      .execute_portal("p_echo_bin_bad", 0, budget, &token)
      .await
      .expect_err("short binary int4 must fail on the planless path");
    assert_eq!(short_binary.sqlstate, "22023");
    sql(session.sync(true).await)?;

    // Only the three accepted calls reached the procedure body.
    let log_after = run_sql(&mut session, "SELECT count(*) FROM la5_06_call_log", budget).await?;
    let Some(ExecOutput::RowSet(after_batch)) = log_after.first() else {
      return Err("expected RowSet for call log count".into());
    };
    assert_eq!(after_batch.row_li[0][0], Some(b"3".as_slice()));

    let reused = sql(session.execute_simple("SELECT 1", budget, &token).await)?;
    assert!(matches!(reused.as_slice(), [ExecOutput::RowSet(_)]));

    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
