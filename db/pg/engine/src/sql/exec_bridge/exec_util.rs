//! Shared error and composite-field helpers for [`PgExecProvider`].

use anydb_exec::{Error as ExecError, SysViewError};
use anydb_pg_proto::ProtoError;
use anydb_pg_sysview::Error as SysviewError;
use anydb_spi_plugin::PluginErr;

pub(super) fn plugin_err_to_exec(err: PluginErr) -> ExecError {
  match err {
    PluginErr::Diag(diag) => match diag.sqlstate {
      "XXS01" => ExecError::SequenceRefill,
      "XXA01" => ExecError::AdvisoryLockWait,
      _ => ExecError::SysView(Box::new(SysViewError {
        sqlstate: diag.sqlstate,
        message: diag.msg,
      })),
    },
    PluginErr::Aborted => ExecError::Canceled,
    PluginErr::UnsupportedType(_) => ExecError::Unsupported("unsupported plugin type"),
    PluginErr::NotFound(_) | PluginErr::ArityMismatch { .. } => {
      ExecError::SysView(Box::new(SysViewError {
        sqlstate: "42883",
        message: err.to_string().into(),
      }))
    }
    other => ExecError::SysView(Box::new(SysViewError {
      sqlstate: "XX000",
      message: other.to_string().into(),
    })),
  }
}

/// Appends one composite text field, quoting when PostgreSQL would.
pub(super) fn push_composite_field(out: &mut String, text: &str) {
  let needs_quote = text.is_empty()
    || text
      .chars()
      .any(|ch| matches!(ch, ',' | '(' | ')' | '"' | '\\') || ch.is_whitespace());
  if !needs_quote {
    out.push_str(text);
    return;
  }
  out.push('"');
  for ch in text.chars() {
    if matches!(ch, '"' | '\\') {
      out.push(ch);
    }
    out.push(ch);
  }
  out.push('"');
}

/// Maps one wire codec failure of a composite row into an executor error.
pub(super) fn record_error(err: ProtoError) -> ExecError {
  ExecError::SysView(Box::new(SysViewError {
    sqlstate: "XX000",
    message: err.to_string().into(),
  }))
}

/// Maps one system-view failure into the executor diagnostic carrier.
pub(super) fn to_exec_error(err: SysviewError) -> ExecError {
  match err {
    SysviewError::LockNotAvailable(_) => ExecError::AdvisoryLockWait,
    SysviewError::SequenceRefill => ExecError::SequenceRefill,
    _ => ExecError::SysView(Box::new(SysViewError {
      sqlstate: err.sqlstate(),
      message: err.to_string().into(),
    })),
  }
}
