//! Forward-only cursors over live executor streams.

use std::{collections::VecDeque, rc::Rc};

use anydb_base::OwnedDatum;
use anydb_exec::{DataRow, Error as ExecError};
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_vm::{Diagnostic, Error, Result as VmResult, RoutineCursorSpi, SqlState};
use hipstr::LocalHipStr;

use super::SqlOutcome;
use crate::sql::exec_bridge::{PortalStream, exec_diag, pull_portal_fut};

/// Forward-only cursor returned by [`super::EmbedRoutineHost<B>`].
pub(crate) enum EmbedCursor<B: KvClient = TiKvClient> {
  /// Rows materialized by a non-query statement or a closed stream.
  Rows {
    /// Column names of the result set.
    col_li: Vec<LocalHipStr<'static>>,
    /// Remaining rows.
    row_li: VecDeque<DataRow>,
    /// Rows fetched so far.
    fetched: u64,
  },
  /// Incremental `PhysExec` stream.
  Stream {
    /// Executor and its context owned by the portal.
    stream: Box<PortalStream<B>>,
    /// Column names of the result set.
    col_li: Vec<LocalHipStr<'static>>,
    /// Rows pulled but not yet handed to the VM.
    buf: VecDeque<DataRow>,
    /// Rows fetched so far.
    fetched: u64,
    /// Whether the stream reached its end.
    done: bool,
  },
}

impl<B: KvClient> EmbedCursor<B> {
  /// Builds a cursor over materialized rows.
  pub(crate) fn rows(outcome: SqlOutcome) -> Self {
    let col_li = outcome
      .column_li
      .iter()
      .map(|col| LocalHipStr::from(col.name.clone()))
      .collect();
    Self::Rows {
      col_li,
      row_li: outcome.row_li.into_iter().collect(),
      fetched: 0,
    }
  }

  /// Builds a cursor over one incremental portal stream.
  pub(crate) fn stream(stream: PortalStream<B>, col_name_li: Rc<Vec<String>>) -> Self {
    let col_li = col_name_li
      .iter()
      .map(|name| LocalHipStr::from(name.clone()))
      .collect();
    Self::Stream {
      stream: Box::new(stream),
      col_li,
      buf: VecDeque::new(),
      fetched: 0,
      done: false,
    }
  }
}

impl<B: KvClient> RoutineCursorSpi for EmbedCursor<B> {
  fn col_name_li(&self) -> &[LocalHipStr<'static>] {
    match self {
      Self::Rows { col_li, .. } | Self::Stream { col_li, .. } => col_li,
    }
  }

  async fn next_row(&mut self) -> VmResult<Option<Vec<OwnedDatum>>> {
    match self {
      Self::Rows {
        row_li, fetched, ..
      } => {
        let row = row_li.pop_front();
        if row.is_some() {
          *fetched = fetched.saturating_add(1);
        }
        Ok(row)
      }
      Self::Stream {
        stream,
        buf,
        fetched,
        done,
        ..
      } => loop {
        if let Some(row) = buf.pop_front() {
          *fetched = fetched.saturating_add(1);
          return Ok(Some(row));
        }
        if *done {
          return Ok(None);
        }
        match pull_portal_fut(&mut stream.exec, &mut stream.exec_ctx).await {
          Ok(Some(chunk)) => {
            for row in 0..chunk.row_len() {
              let mut value_li = Vec::with_capacity(chunk.col_len());
              for col in 0..chunk.col_len() {
                value_li.push(chunk.owned(row, col).unwrap_or(OwnedDatum::Null));
              }
              buf.push_back(value_li);
            }
          }
          Ok(None) => *done = true,
          Err(ExecError::SequenceRefill) => {
            return Err(Error::Raised(Box::new(Diagnostic::new(
              SqlState::TRANSACTION_TIMEOUT,
              LocalHipStr::from("sequence refill required"),
            ))));
          }
          Err(err) => {
            let diag = exec_diag(err);
            let Some(state) = SqlState::new(diag.sqlstate) else {
              return Err(Error::InvalidSqlState(LocalHipStr::from(
                diag.sqlstate.to_owned(),
              )));
            };
            return Err(Error::Raised(Box::new(Diagnostic::new(
              state,
              LocalHipStr::from(diag.message),
            ))));
          }
        }
      },
    }
  }

  fn row_count(&self) -> u64 {
    match self {
      Self::Rows { fetched, .. } | Self::Stream { fetched, .. } => *fetched,
    }
  }
}
