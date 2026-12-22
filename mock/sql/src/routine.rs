//! Deterministic in-memory mock implementations of [`RoutineHostSpi`] and [`RoutineCursorSpi`].

use anydb_spi_sql::{
  RoutineCall, RoutineCursorSpi, RoutineHostSpi, RoutineOut, SqlErr, SqlResult,
};
use anydb_spi_type::{OwnedDatum, SqlType};
use ihash::{HashMap, HashMapExt};

/// Canned behavior configured for a mock routine.
#[derive(Debug, Clone, PartialEq)]
pub enum MockRoutineKind {
  /// Always return `VOID`.
  Void,
  /// Always return a fixed scalar value.
  Scalar(OwnedDatum),
  /// Echo the first argument back as a scalar value (or `NULL` if empty).
  EchoFirst,
  /// Stream or return a fixed row set with declared column types.
  RowSet {
    /// Column SQL types in projection order.
    col_type_li: Vec<SqlType>,
    /// Rows yielded sequentially by a cursor or returned materialized.
    row_li: Vec<Vec<OwnedDatum>>,
  },
  /// Fail with the supplied [`SqlErr`].
  Fail(SqlErr),
}

/// Deterministic in-memory streaming cursor implementing [`RoutineCursorSpi`].
#[derive(Debug, Clone)]
pub struct MockRoutineCursor {
  col_type_li: Vec<SqlType>,
  row_li: Vec<Vec<OwnedDatum>>,
  pos: usize,
  closed: bool,
}

impl MockRoutineCursor {
  /// Creates a cursor backed by `row_li`.
  pub const fn new(col_type_li: Vec<SqlType>, row_li: Vec<Vec<OwnedDatum>>) -> Self {
    Self {
      col_type_li,
      row_li,
      pos: 0,
      closed: false,
    }
  }
}

impl RoutineCursorSpi for MockRoutineCursor {
  fn col_type_li(&self) -> &[SqlType] {
    &self.col_type_li
  }

  async fn next_row(&mut self) -> SqlResult<Option<Vec<OwnedDatum>>> {
    if self.closed {
      return Err(SqlErr::CursorExhausted);
    }
    let Some(row) = self.row_li.get(self.pos).cloned() else {
      return Ok(None);
    };
    self.pos += 1;
    Ok(Some(row))
  }

  async fn close(mut self) -> SqlResult<()> {
    self.closed = true;
    Ok(())
  }
}

/// Recorded nested SQL statement and positional parameters.
pub type ExecLogEntry = (Box<str>, Vec<OwnedDatum>);

/// Deterministic single-threaded routine host backed by [`ihash::HashMap`].
#[derive(Debug, Default)]
pub struct MockRoutineHost {
  registry_map: HashMap<Box<str>, MockRoutineKind>,
  /// Recorded nested SQL invocations issued via [`RoutineHostSpi::exec_sql`].
  pub exec_log_li: Vec<ExecLogEntry>,
  /// Number of streaming cursors opened so far.
  pub cursor_open_cnt: u64,
}

impl MockRoutineHost {
  /// Constructs an empty mock routine host.
  pub fn new() -> Self {
    Self {
      registry_map: HashMap::new(),
      exec_log_li: Vec::new(),
      cursor_open_cnt: 0,
    }
  }

  /// Registers or replaces a routine handler under optional `schema` and `name`.
  pub fn register(&mut self, schema: Option<&str>, name: &str, kind: MockRoutineKind) {
    let key = routine_key(schema, name);
    self.registry_map.insert(key, kind);
  }

  fn lookup(&self, schema: Option<&str>, name: &str) -> Option<&MockRoutineKind> {
    let key = routine_key(schema, name);
    self.registry_map.get(&key)
  }
}

fn routine_key(schema: Option<&str>, name: &str) -> Box<str> {
  match schema {
    Some(ns) => format!("{}.{}", ns.to_ascii_lowercase(), name.to_ascii_lowercase()).into_boxed_str(),
    None => name.to_ascii_lowercase().into_boxed_str(),
  }
}

impl RoutineHostSpi for MockRoutineHost {
  type Cursor = MockRoutineCursor;

  async fn invoke(&mut self, call: &RoutineCall) -> SqlResult<RoutineOut> {
    let Some(spec) = self.lookup(call.schema.as_deref(), &call.name) else {
      return Err(SqlErr::RoutineNotFound(call.name.clone()));
    };
    match spec {
      MockRoutineKind::Void => Ok(RoutineOut::Void),
      MockRoutineKind::Scalar(val) => Ok(RoutineOut::Scalar(val.clone())),
      MockRoutineKind::EchoFirst => Ok(RoutineOut::Scalar(
        call.arg_li.first().cloned().unwrap_or(OwnedDatum::Null),
      )),
      MockRoutineKind::RowSet { row_li, .. } => {
        if call.is_set_returning {
          self.cursor_open_cnt += 1;
          Ok(RoutineOut::Cursor(self.cursor_open_cnt))
        } else {
          Ok(RoutineOut::RowSet(row_li.clone()))
        }
      }
      MockRoutineKind::Fail(err) => Err(err.clone()),
    }
  }

  async fn open_cursor(&mut self, call: &RoutineCall) -> SqlResult<Self::Cursor> {
    let Some(spec) = self.lookup(call.schema.as_deref(), &call.name) else {
      return Err(SqlErr::RoutineNotFound(call.name.clone()));
    };
    match spec {
      MockRoutineKind::RowSet {
        col_type_li,
        row_li,
      } => {
        let cursor = MockRoutineCursor::new(col_type_li.clone(), row_li.clone());
        self.cursor_open_cnt += 1;
        Ok(cursor)
      }
      MockRoutineKind::Fail(err) => Err(err.clone()),
      _ => Err(SqlErr::RoutineFail(
        format!("routine '{}' is not set-returning", call.name).into_boxed_str(),
      )),
    }
  }

  async fn exec_sql(&mut self, sql: &str, param_li: &[OwnedDatum]) -> SqlResult<u64> {
    self.exec_log_li.push((sql.into(), param_li.to_vec()));
    Ok(u64::try_from(param_li.len()).unwrap_or(u64::MAX).max(1))
  }

  fn has_routine(&self, schema: Option<&str>, name: &str) -> bool {
    self.lookup(schema, name).is_some()
  }
}
