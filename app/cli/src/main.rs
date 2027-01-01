//! `anydb` entry point.

use std::{
  io::{self, BufWriter, Write},
  process::ExitCode,
};

use anydb_cli::{cli::parse_arg_checked, error::Error};

/// Parses the command line and runs one command.
#[hio::main]
async fn main() -> ExitCode {
  let matches = match parse_arg_checked() {
    Ok(Some(matches)) => matches,
    Ok(None) => return ExitCode::SUCCESS,
    Err(error) => return exit_err(&error),
  };
  let stdout = io::stdout();
  let mut out = BufWriter::new(stdout.lock());
  let result = anydb_cli::run(&matches, &mut out).await;
  let flush_result = out.flush();
  let final_result = match result {
    Ok(()) => flush_result.map_err(Error::from),
    Err(error) => Err(error),
  };
  match final_result {
    Ok(()) => ExitCode::SUCCESS,
    Err(error) => exit_err(&error),
  }
}

fn exit_err(error: &Error) -> ExitCode {
  let mut err = io::stderr();
  let _ = writeln!(err, "error: {error}");
  if error.needs_privilege_hint() {
    let _ = writeln!(
      err,
      "hint: the requested value exceeds the org ceiling; lower it or ask a OrgAdmin"
    );
  }
  ExitCode::FAILURE
}
