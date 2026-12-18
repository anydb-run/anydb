//! r7a2c: JSON table functions observe CPU limits and cancellation while materializing.

use core::cell::Cell;
use std::{error, num::NonZeroU32};

use anydb_base::{
  JsonbDoc, OwnedDatum, Result as BaseResult, SqlType, TimeoutBudget,
  cpu::{CpuClock, CpuMeter},
};
use anydb_exec::{
  Error as ExecError, ExecContext, PhysExec, Result as ExecResult, ScalarExpr, SyncCheckpoint,
  TableFuncExec, TableFuncSpec, json_each_col_li_tick, json_record_col_li_tick,
  jsonb_array_element_li_tick, jsonb_each_col_li_tick, jsonb_object_key_li_tick,
};
use anydb_plan::TableFunc;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

thread_local! {
  static CLOCK_NS: Cell<u64> = const { Cell::new(0) };
  static CLOCK_STEP: Cell<u64> = const { Cell::new(1_000_000) };
}

struct SteppingClock;

impl CpuClock for SteppingClock {
  fn thread_ns() -> BaseResult<u64> {
    CLOCK_NS.with(|now| {
      let next = now.get().saturating_add(CLOCK_STEP.with(Cell::get));
      now.set(next);
      Ok(next)
    })
  }
}

fn meter(step_ns: u64) -> Result<CpuMeter, Box<dyn error::Error>> {
  CLOCK_NS.with(|cell| cell.set(0));
  CLOCK_STEP.with(|cell| cell.set(step_ns));
  let limit = NonZeroU32::new(1).ok_or("one millisecond limit")?;
  Ok(CpuMeter::with_clock::<SteppingClock>(Some(limit)))
}

fn big_object() -> String {
  let mut raw = String::from("{");
  for index in 0..2_000usize {
    if index > 0 {
      raw.push(',');
    }
    raw.push_str(&format!("\"k{index}\":{index}"));
  }
  raw.push('}');
  raw
}

fn big_array() -> String {
  let mut raw = String::from("[");
  for index in 0..2_000usize {
    if index > 0 {
      raw.push(',');
    }
    raw.push_str(&format!("{index}"));
  }
  raw.push(']');
  raw
}

fn big_recordset() -> String {
  let mut raw = String::from("[");
  for index in 0..2_000usize {
    if index > 0 {
      raw.push(',');
    }
    raw.push_str(&format!("{{\"a\":{index},\"b\":{index}}}"));
  }
  raw.push(']');
  raw
}

fn jsonb_doc(raw: &str) -> Result<JsonbDoc, Box<dyn error::Error>> {
  JsonbDoc::from_json_str(raw).map_err(|err| format!("jsonb build failed: {err}").into())
}

fn assert_cpu_limit(step_ns: u64, work: impl FnOnce() -> ExecResult<()>) -> TestResult {
  let rt = MockRuntime::new()?;
  let mut meter = meter(step_ns)?;
  let outcome = rt.block_on(Box::pin(async { meter.track(async { work() }).await }));
  match outcome {
    Ok(Err(err)) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Err(err) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Ok(Ok(())) => Err("json table function finished without observing the CPU limit".into()),
  }
}

fn assert_cancel(work: impl FnOnce(&SyncCheckpoint) -> ExecResult<()>) -> TestResult {
  let source = AbortSource::new();
  source.abort();
  let checkpoint = SyncCheckpoint::new(TimeoutBudget::empty(), Some(source.token()));
  match work(&checkpoint) {
    Err(ExecError::Canceled) => Ok(()),
    Ok(()) => Err("json table function finished without observing cancellation".into()),
    Err(err) => Err(format!("unexpected json table function error: {err:?}").into()),
  }
}

#[test]
fn jsonb_table_functions_observe_cpu_and_cancel() -> TestResult {
  let object = jsonb_doc(&big_object())?;
  let array = jsonb_doc(&big_array())?;
  for func in [TableFunc::JsonbEach, TableFunc::JsonbEachText] {
    let value = OwnedDatum::Jsonb(object.clone());
    assert_cpu_limit(1_000_000, || {
      let checkpoint = SyncCheckpoint::none();
      let mut tick = |step| checkpoint.tick(step);
      jsonb_each_col_li_tick(func, Some(value), &mut tick).map(|_| ())
    })?;
    let value = OwnedDatum::Jsonb(object.clone());
    assert_cancel(|checkpoint| {
      let mut tick = |step| checkpoint.tick(step);
      jsonb_each_col_li_tick(func, Some(value), &mut tick).map(|_| ())
    })?;
  }
  for func in [
    TableFunc::JsonbArrayElements,
    TableFunc::JsonbArrayElementsText,
  ] {
    let value = OwnedDatum::Jsonb(array.clone());
    assert_cpu_limit(1_000_000, || {
      let checkpoint = SyncCheckpoint::none();
      let mut tick = |step| checkpoint.tick(step);
      jsonb_array_element_li_tick(func, Some(value), &mut tick).map(|_| ())
    })?;
    let value = OwnedDatum::Jsonb(array.clone());
    assert_cancel(|checkpoint| {
      let mut tick = |step| checkpoint.tick(step);
      jsonb_array_element_li_tick(func, Some(value), &mut tick).map(|_| ())
    })?;
  }
  let value = OwnedDatum::Jsonb(object.clone());
  assert_cpu_limit(1_000_000, || {
    let checkpoint = SyncCheckpoint::none();
    let mut tick = |step| checkpoint.tick(step);
    jsonb_object_key_li_tick(Some(value), &mut tick).map(|_| ())
  })?;
  let value = OwnedDatum::Jsonb(object);
  assert_cancel(|checkpoint| {
    let mut tick = |step| checkpoint.tick(step);
    jsonb_object_key_li_tick(Some(value), &mut tick).map(|_| ())
  })
}

#[test]
fn json_each_parser_observes_cpu_and_cancel() -> TestResult {
  let raw = big_object();
  let value = OwnedDatum::Text(raw.as_str().into());
  assert_cpu_limit(1_000_000, || {
    let checkpoint = SyncCheckpoint::none();
    let mut tick = |step| checkpoint.tick(step);
    json_each_col_li_tick(Some(value), &mut tick).map(|_| ())
  })?;
  let value = OwnedDatum::Text(raw.as_str().into());
  assert_cancel(|checkpoint| {
    let mut tick = |step| checkpoint.tick(step);
    json_each_col_li_tick(Some(value), &mut tick).map(|_| ())
  })
}

#[test]
fn json_recordset_observes_cpu_and_cancel() -> TestResult {
  let document = jsonb_doc(&big_recordset())?;
  let col_def_li = vec![
    ("a".to_owned(), SqlType::Int8),
    ("b".to_owned(), SqlType::Int8),
  ];
  let value = OwnedDatum::Jsonb(document.clone());
  assert_cpu_limit(1_000_000, || {
    let checkpoint = SyncCheckpoint::none();
    let mut tick = |step| checkpoint.tick(step);
    json_record_col_li_tick(
      TableFunc::JsonbToRecordset,
      Some(value),
      &col_def_li,
      &mut tick,
    )
    .map(|_| ())
  })?;
  let value = OwnedDatum::Jsonb(document);
  assert_cancel(|checkpoint| {
    let mut tick = |step| checkpoint.tick(step);
    json_record_col_li_tick(
      TableFunc::JsonbToRecordset,
      Some(value),
      &col_def_li,
      &mut tick,
    )
    .map(|_| ())
  })
}

#[test]
fn json_table_function_executor_observes_cpu_limit() -> TestResult {
  let raw = big_object();
  let spec = TableFuncSpec {
    func: TableFunc::JsonEach,
    arg_li: vec![ScalarExpr::Const(OwnedDatum::Text(raw.as_str().into()))],
    col_def_li: Vec::new(),
    ordinality: false,
    col_len: 2,
    out_ty: vec![SqlType::Text, SqlType::Text],
    ext_name: None,
    sql_srf_row_li: None,
  };
  let rt = MockRuntime::new()?;
  let mut meter = meter(1_000_000)?;
  let outcome = rt.block_on(Box::pin(async {
    let mut exec = PhysExec::TableFunc(Box::new(TableFuncExec::new(spec)));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    meter
      .track(async {
        while exec.next_chunk(&mut ctx).await?.is_some() {}
        Ok::<(), ExecError>(())
      })
      .await
  }));
  match outcome {
    Ok(Err(err)) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Err(err) => {
      assert_eq!(err.sqlstate(), "57014", "{err:?}");
      assert!(err.to_string().contains("CPU"), "{err:?}");
      Ok(())
    }
    Ok(Ok(())) => Err("table function executor finished without observing the CPU limit".into()),
  }
}
