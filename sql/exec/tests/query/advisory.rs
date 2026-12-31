use std::vec::IntoIter;

#[test]
fn window_jsonb_object_agg_rejects_null_keys_and_slides() -> TestResult {
  let rt = MockRuntime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Text("a".into()), int(1)],
        vec![OwnedDatum::Text("b".into()), int(2)],
      ],
    );
    let spec = WindowSpec {
      partition_col_li: Vec::new(),
      order_key_li: Vec::new(),
      func: WindowFuncSpec::AggregatePairExpr(
        AggFunc::JsonbObjectAgg,
        ScalarExpr::Col(0),
        ScalarExpr::Col(1),
      ),
      filter: None,
      frame: Some(FrameSpec {
        unit: FrameUnit::Rows,
        start: FrameBound::CurrentRow,
        end: Some(FrameBound::Following(1)),
        exclusion: FrameExclusion::NoOthers,
      }),
    };
    let exec = WindowExec::new(
      input,
      vec![spec],
      2,
      vec![SqlType::Text, SqlType::Int8, SqlType::Jsonb],
    );
    let mut exec = PhysExec::Window(Box::new(exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let row_li = collect(&mut exec, &mut ctx).await?;
    let json_at = |row_idx: usize| -> String {
      let OwnedDatum::Jsonb(raw) = &row_li[row_idx][2] else {
        panic!("expected jsonb");
      };
      raw.to_json_string()
    };
    assert_eq!(json_at(0), r#"{"a":1,"b":2}"#);
    assert_eq!(json_at(1), r#"{"b":2}"#);

    let null_input = value_exec(
      vec![SqlType::Text, SqlType::Int8],
      vec![vec![OwnedDatum::Null, int(9)]],
    );
    let null_exec = WindowExec::new(
      null_input,
      vec![WindowSpec {
        partition_col_li: Vec::new(),
        order_key_li: Vec::new(),
        func: WindowFuncSpec::AggregatePairExpr(
          AggFunc::JsonbObjectAgg,
          ScalarExpr::Col(0),
          ScalarExpr::Col(1),
        ),
        filter: None,
        frame: Some(FrameSpec {
          unit: FrameUnit::Rows,
          start: FrameBound::UnboundedPreceding,
          end: Some(FrameBound::UnboundedFollowing),
          exclusion: FrameExclusion::NoOthers,
        }),
      }],
      2,
      vec![SqlType::Text, SqlType::Int8, SqlType::Jsonb],
    );
    let mut null_exec = PhysExec::Window(Box::new(null_exec));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    let err = collect(&mut null_exec, &mut ctx)
      .await
      .expect_err("jsonb_object_agg must reject a NULL key");
    assert!(matches!(
      err.downcast_ref::<Error>(),
      Some(Error::NullValueNotAllowed(_))
    ));
    Ok(())
  }));
  res
}

#[test]
fn advisory_lock_wait_retries_and_wakes_in_async_operators() -> TestResult {
  use std::{
    cell::Cell,
    future::{Future, pending},
    rc::Rc,
  };

  use anydb_exec::{
    Error as ExecError, FilterExec, Predicate, ProjectExec, Result as ExecResult, SysEvalHost,
    SysViewHostSpi,
  };
  use anydb_expr::{ExprNode, FuncId};
  use anydb_plan::{ExprTy, PlanIr};
  use anydb_sql_dialect::{PgDialect, SysViewProviderSpi};
  use hio::{Either, select};
  use hio_exec::sleep;
  use hio_sync::{AbortSource, Notify};

  #[derive(Clone)]
  struct MockAdvisoryHost {
    locked: Rc<Cell<bool>>,
    notify: Rc<Notify>,
  }

  impl SysViewProviderSpi for MockAdvisoryHost {
    fn is_system_schema(_schema: &str) -> bool {
      false
    }
    fn implicit_system_schema() -> Option<&'static str> {
      None
    }
    fn system_schema_id() -> SchemaId {
      SchemaId::new(0)
    }
    fn system_schema_name() -> &'static str {
      ""
    }
    fn is_system_relation(_schema: &str, _name: &str) -> bool {
      false
    }
    fn is_billing_view(_view_id: u32) -> bool {
      false
    }
    fn is_org_scope_view(_view_id: u32) -> bool {
      false
    }
    fn is_readonly_system_id(_id: u32) -> bool {
      false
    }
  }

  impl SysViewHostSpi for MockAdvisoryHost {
    type ScanCursor = IntoIter<DataRow>;

    fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
      Err(ExecError::Invalid("composite rows are unsupported"))
    }

    fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
      Err(ExecError::Invalid("composite rows are unsupported"))
    }

    fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
      if name == "pg_advisory_lock" {
        if self.locked.get() {
          return Err(ExecError::AdvisoryLockWait);
        }
        self.locked.set(true);
        return Ok(OwnedDatum::Null);
      }
      if name == "pg_try_advisory_lock" {
        return Ok(OwnedDatum::Bool(!self.locked.get()));
      }
      Ok(OwnedDatum::Null)
    }

    fn resolve_relation_id(&self, _text: &str) -> ExecResult<u32> {
      Ok(0)
    }

    fn setting(&self, _name: &str) -> Option<String> {
      None
    }

    fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
      Ok(Vec::new().into_iter())
    }

    fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

    fn eval_typeof(&self, _value: &OwnedDatum, _fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
      Ok(OwnedDatum::Null)
    }

    fn wait_advisory(&self) -> impl Future<Output = ExecResult<()>> {
      let notify = Rc::clone(&self.notify);
      async move {
        notify.notified().await;
        Ok(())
      }
    }

    fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
      Err(Error::Invalid("regnamespace resolution is unavailable"))
    }

    fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
      Err(Error::Invalid("reg* name resolution is unavailable"))
    }

    fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
      Err(Error::Invalid("reg* name rendering is unavailable"))
    }

    async fn refill_sequence(&self) -> ExecResult<()> {
      Err(Error::SequenceRefill)
    }

    fn begin_eval(&self) {}

    fn reset_eval_cursor(&self) {}

    fn finish_eval(&self) {}
  }

  let rt = MockRuntime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let locked = Rc::new(Cell::new(true));
    let notify = Rc::new(Notify::new());
    let host = Rc::new(SysEvalHost::new(MockAdvisoryHost {
      locked: Rc::clone(&locked),
      notify: Rc::clone(&notify),
    }));

    let mut plan = PlanIr::new();
    let arg_id = plan
      .push_expr(
        ExprNode::Int8(42),
        ExprTy {
          sql_type: SqlType::Int8,
          nullable: false,
        },
      )
      .expect("arg");
    let start = u32::try_from(plan.expr_arg_li.len()).expect("start");
    plan.expr_arg_li.push(arg_id);
    let end = u32::try_from(plan.expr_arg_li.len()).expect("end");
    let arg_range = start..end;
    let call_id = plan
      .push_expr(
        ExprNode::FuncCall {
          id: FuncId::ExtFunc,
          arg_li: arg_range,
        },
        ExprTy {
          sql_type: SqlType::Void,
          nullable: true,
        },
      )
      .expect("call");
    plan
      .set_func_name(call_id, "pg_advisory_lock")
      .expect("func name");
    let plan_rc = Rc::new(plan);
    let expr = ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&plan_rc),
      expr: call_id,
      slot: Rc::new(Default::default()),
    }));

    // 1. ProjectExec retries cooperatively until unlocked (including multi-column
    // fallback replay where an earlier column succeeds before a later column yields).
    let try_start = u32::try_from(plan_rc.expr_arg_li.len()).expect("try_start");
    let mut multi_plan = (*plan_rc).clone();
    multi_plan.expr_arg_li.push(arg_id);
    let try_end = u32::try_from(multi_plan.expr_arg_li.len()).expect("try_end");
    let try_call_id = multi_plan
      .push_expr(
        ExprNode::FuncCall {
          id: FuncId::ExtFunc,
          arg_li: try_start..try_end,
        },
        ExprTy {
          sql_type: SqlType::Bool,
          nullable: false,
        },
      )
      .expect("try_call");
    multi_plan
      .set_func_name(try_call_id, "pg_try_advisory_lock")
      .expect("try func name");
    let multi_plan_rc = Rc::new(multi_plan);
    let try_expr = ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&multi_plan_rc),
      expr: try_call_id,
      slot: Rc::new(Default::default()),
    }));
    let lock_expr = ScalarExpr::Bound(Box::new(BoundScalar {
      plan: multi_plan_rc,
      expr: call_id,
      slot: Rc::new(Default::default()),
    }));
    let mut multi_proj = PhysExec::Project(ProjectExec::new(
      value_exec(vec![SqlType::Int8], vec![vec![int(1)], vec![int(2)]]),
      vec![try_expr, lock_expr],
      vec![SqlType::Bool, SqlType::Void],
    ));
    let mut ctx =
      ExecContext::<PgDialect, MockAdvisoryHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host));
    let multi_chunk = match select(multi_proj.next_chunk(&mut ctx), async {
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res?.expect("multi-column project chunk"),
      Either::Right(()) => panic!("timer branch unexpectedly finished before executor"),
    };
    assert_eq!(multi_chunk.row_len(), 2);
    assert_eq!(multi_chunk.owned(0, 0), Some(OwnedDatum::Bool(true)));
    assert_eq!(multi_chunk.owned(1, 0), Some(OwnedDatum::Bool(true)));
    assert!(locked.get());

    // Keep `locked == true` for subsequent single-column cooperative checks.
    let mut proj = PhysExec::Project(ProjectExec::new(
      value_exec(vec![SqlType::Int8], vec![vec![int(1)]]),
      vec![expr.clone()],
      vec![SqlType::Void],
    ));
    let chunk = match select(proj.next_chunk(&mut ctx), async {
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res?.expect("project chunk"),
      Either::Right(()) => panic!("timer branch unexpectedly finished before executor"),
    };
    assert_eq!(chunk.row_len(), 1);
    assert!(locked.get());

    // 2. ValuesExec retries cooperatively when lock is initially held.
    let mut exec = PhysExec::Values(ValuesExec::from_expr_li(
      vec![SqlType::Void],
      vec![vec![expr.clone()]],
    ));
    let chunk = match select(exec.next_chunk(&mut ctx), async {
      sleep(Duration::from_millis(10)).await;
      locked.set(false);
      notify.notify_waiter_li();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res?.expect("values chunk"),
      Either::Right(()) => panic!("timer branch unexpectedly finished before executor"),
    };
    assert_eq!(chunk.row_len(), 1);
    assert!(locked.get());

    // 3. FilterExec respects deadline and AbortToken cancellation while waiting.
    let mut filter = PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8], vec![vec![int(1)]]),
      Predicate::IsNull(expr.clone()),
      vec![SqlType::Int8],
    ));
    let deadline = Instant::now() + Duration::from_millis(15);
    let mut timeout_ctx = ExecContext::<PgDialect, MockAdvisoryHost, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(deadline), None, None),
    )
    .with_sys_host(Rc::clone(&host));
    let err = filter
      .next_chunk(&mut timeout_ctx)
      .await
      .expect_err("must timeout");
    assert_eq!(err.sqlstate(), "57014");

    // 4. AbortToken cancels a waiting FilterExec immediately.
    let abort_src = AbortSource::new();
    let mut abort_filter = PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8], vec![vec![int(1)]]),
      Predicate::IsNull(expr),
      vec![SqlType::Int8],
    ));
    let mut abort_ctx =
      ExecContext::<PgDialect, MockAdvisoryHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host))
        .with_abort(abort_src.token());
    let err = match select(abort_filter.next_chunk(&mut abort_ctx), async {
      sleep(Duration::from_millis(5)).await;
      abort_src.abort();
      pending::<()>().await;
    })
    .await
    {
      Either::Left(res) => res.expect_err("must cancel"),
      Either::Right(()) => panic!("timer branch unexpectedly finished before executor"),
    };
    assert_eq!(err.sqlstate(), "57014");
    Ok(())
  }));
  res
}

#[test]
fn aggregate_local_order_by_sorts_collected_items() -> TestResult {
  use anydb_exec::AggOrderKey;

  let rt = MockRuntime::new()?;
  let res: TestResult = rt.block_on(Box::pin(async {
    let input = value_exec(
      vec![SqlType::Text, SqlType::Int8],
      vec![
        vec![OwnedDatum::Text("b".into()), int(2)],
        vec![OwnedDatum::Text("a".into()), int(3)],
        vec![OwnedDatum::Text("c".into()), int(1)],
        vec![OwnedDatum::Text("d".into()), OwnedDatum::Null],
      ],
    );
    let mut array = AggSpec::new(AggFunc::ArrayAgg, Some(ScalarExpr::Col(0)));
    array.order_li.push(AggOrderKey {
      expr: ScalarExpr::Col(1),
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    });
    let mut text = AggSpec::new(AggFunc::StringAgg, Some(ScalarExpr::Col(0)));
    text.delim = Some(ScalarExpr::Const(OwnedDatum::Text("|".into())));
    text.order_li.push(AggOrderKey {
      expr: ScalarExpr::Col(1),
      dir: SortDir::Desc,
      null_order: NullOrder::First,
    });
    let mut exec = PhysExec::Aggregate(Box::new(AggregateExec::new(
      input,
      Vec::new(),
      Vec::new(),
      vec![array, text],
      vec![SqlType::TextArray, SqlType::Text],
    )));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new(TimeoutBudget::empty());
    assert_eq!(
      collect(&mut exec, &mut ctx).await?,
      vec![vec![
        OwnedDatum::Array(
          SqlArray::from_owned_slice(
            SqlType::Text,
            &[
              OwnedDatum::Text("c".into()),
              OwnedDatum::Text("b".into()),
              OwnedDatum::Text("a".into()),
              OwnedDatum::Text("d".into()),
            ],
          )
          .expect("ordered array_agg")
        ),
        OwnedDatum::Text("d|a|b|c".into()),
      ]]
    );
    Ok(())
  }));
  res
}
