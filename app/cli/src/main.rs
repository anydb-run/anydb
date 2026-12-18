//! `anydb` entry point.

use std::{
  io::{self, BufWriter, Write},
  process::ExitCode,
};

use anydb_cli::cli::parse_arg;

/// Parses the command line and runs one command.
#[hio::main]
async fn main() -> ExitCode {
  let Some(matches) = parse_arg() else {
    return ExitCode::SUCCESS;
  };
  let stdout = io::stdout();
  let mut out = BufWriter::new(stdout.lock());
  let result = anydb_cli::run(&matches, &mut out).await;
  let _ = out.flush();
  let code = match result {
    Ok(()) => ExitCode::SUCCESS,
    Err(error) => {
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
  };
  // Release pooled HTTP connections while thread-local state is still alive.
  hio_req::clear_default_client();
  code
}
