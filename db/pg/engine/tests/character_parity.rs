//! Run the recorded single-column PG probes on the embedded engine.

use core::str;
use std::{
  env, error,
  ffi::OsStr,
  fmt::Write as FmtWrite,
  fs::File,
  io::{self, Read, Write},
  os::fd::{FromRawFd, RawFd},
  path::Path,
};

use anydb_base::TimeoutBudget;
use anydb_pg_proto::{ExecOutput, SqlSessionSpi};
use hio::{
  MockRuntime, Runtime, current_driver, join,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  spawn_blocking,
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_sync::AbortSource;

#[path = "support/ddl.rs"]
mod ddl;
mod support;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

// Each expected line is either an unaligned psql row or its statement's SQLSTATE.
const PROBE: &[(&str, &str)] = &[
  ("SELECT 'abc'::varchar(10485761)", "#22023"),
  ("SELECT 'abc'::varchar(0)", "#22023"),
  ("SELECT 'abc'::varchar(2,3)", "#42601"),
  (
    "SELECT ARRAY['abc','中文国',NULL]::varchar(2)[]",
    "{ab,中文,NULL}\n#00000",
  ),
  ("SELECT '{abc}'::varchar(2)[]", "{ab}\n#00000"),
  (
    "SELECT ARRAY['abcdef']::varchar(8)[]::varchar(2)[]",
    "{ab}\n#00000",
  ),
  (
    "CREATE TABLE uc_char(id int PRIMARY KEY, c char(2))",
    "#00000",
  ),
  ("INSERT INTO uc_char VALUES (1,'xyz')", "#22001"),
  ("INSERT INTO uc_char VALUES (2,'z')", "#00000"),
  ("UPDATE uc_char SET c='xyz' WHERE id=2", "#22001"),
  ("INSERT INTO uc_char SELECT 3,'xyz'::text", "#22001"),
  ("SELECT c FROM uc_char ORDER BY id", "z \n#00000"),
  (
    "SELECT octet_length(c) FROM uc_char WHERE id=2",
    "2\n#00000",
  ),
  ("SELECT bit_length(c) FROM uc_char WHERE id=2", "8\n#00000"),
  ("SELECT length(c) FROM uc_char WHERE id=2", "1\n#00000"),
  ("SELECT bit_length('中'::char(3))", "24\n#00000"),
  (
    "CREATE TABLE uc_arr(id int PRIMARY KEY, v varchar(2)[])",
    "#00000",
  ),
  ("INSERT INTO uc_arr VALUES (1,ARRAY['abc'])", "#22001"),
  (
    "INSERT INTO uc_arr VALUES (2,ARRAY['abc']::varchar(2)[])",
    "#00000",
  ),
  ("SELECT v FROM uc_arr ORDER BY id", "{ab}\n#00000"),
  (
    "CREATE TABLE uc_alter(id int PRIMARY KEY, v varchar(8))",
    "#00000",
  ),
  ("INSERT INTO uc_alter VALUES(1,'abc')", "#00000"),
  (
    "ALTER TABLE uc_alter ALTER COLUMN v TYPE varchar(10) USING upper(v)",
    "#00000",
  ),
  ("SELECT v FROM uc_alter", "ABC\n#00000"),
  (
    "ALTER TABLE uc_alter ALTER COLUMN v TYPE varchar(2)",
    "#22001",
  ),
  ("SELECT v FROM uc_alter", "ABC\n#00000"),
  (
    "ALTER TABLE uc_alter ALTER COLUMN v TYPE varchar(2) USING v::varchar(2)",
    "#00000",
  ),
  ("SELECT v FROM uc_alter", "AB\n#00000"),
  ("BEGIN", "#00000"),
  (
    "ALTER TABLE uc_alter ALTER COLUMN v TYPE varchar(2) USING 'xx'",
    "#00000",
  ),
  ("SELECT v FROM uc_alter", "xx\n#00000"),
  ("ROLLBACK", "#00000"),
  ("SELECT v FROM uc_alter", "AB\n#00000"),
];

#[test]
fn character_and_rewrite_parity() -> TestResult {
  let anydb = MockRuntime::new()?.block_on(Box::pin(async {
    let (_, mut session, ..) = ddl::new_session().await?;
    let abort = AbortSource::new();
    let mut actuals = Vec::with_capacity(PROBE.len());
    for &(sql, _) in PROBE {
      let mut actual = String::new();
      match session
        .execute_simple(sql, TimeoutBudget::empty(), &abort.token())
        .await
      {
        Ok(out_li) => {
          for out in out_li {
            if let ExecOutput::RowSet(batch) = out {
              for row in batch.row_li {
                let mut cell = row.iter();
                let value = cell.next().ok_or("one column")?.ok_or("non-null result")?;
                assert!(cell.next().is_none());
                actual.push_str(str::from_utf8(value)?);
                actual.push('\n');
              }
            }
          }
          actual.push_str("#00000");
        }
        Err(diag) => actual = format!("#{}", diag.sqlstate),
      }
      actuals.push(actual);
    }
    Ok::<Vec<String>, Box<dyn error::Error>>(actuals)
  }))?;

  let mut diff = Vec::new();
  for (index, &(sql, expected)) in PROBE.iter().enumerate() {
    if anydb[index].as_str() != expected {
      diff.push(format!(
        "{sql}  expected {expected:?}, received {:?}",
        anydb[index]
      ));
    }
  }
  assert!(diff.is_empty(), "{}", diff.join("\n"));

  if let Some(container) = env::var_os("ANYDB_PG_CONTAINER").filter(|val| !val.is_empty()) {
    let pg = run_pg_container_probes(&container)?;
    let mut pg_diff = Vec::new();
    for (index, &(sql, expected)) in PROBE.iter().enumerate() {
      if pg[index].as_str() != expected || pg[index] != anydb[index] {
        pg_diff.push(format!(
          "{sql}  expected {expected:?}, anydb {:?}, pg {:?}",
          anydb[index], pg[index]
        ));
      }
    }
    assert!(pg_diff.is_empty(), "{}", pg_diff.join("\n"));
  }
  Ok(())
}

const PROBE_START: &str = "__PROBE_START__";
const PROBE_STATE: &str = "__PROBE_STATE__";

fn build_pg_probe_script() -> Result<String, Box<dyn error::Error>> {
  let mut script = String::from("SET search_path = pg_temp;\n");
  for &(sql, _) in PROBE {
    writeln!(script, "\\echo {PROBE_START}")?;
    writeln!(script, "{sql};")?;
    writeln!(script, "\\echo {PROBE_STATE} :SQLSTATE")?;
  }
  script.push_str("DROP TABLE IF EXISTS pg_temp.uc_char, pg_temp.uc_arr, pg_temp.uc_alter;\n");
  Ok(script)
}

fn parse_pg_probe_stdout(stdout: &str) -> Result<Vec<String>, Box<dyn error::Error>> {
  let start_line = format!("{PROBE_START}\n");
  let state_prefix = format!("{PROBE_STATE} ");
  let state_nl_prefix = format!("\n{state_prefix}");
  let mut rest = stdout;
  let mut out = Vec::with_capacity(PROBE.len());

  for (idx, &(sql, _)) in PROBE.iter().enumerate() {
    let Some(start_pos) = rest.find(&start_line) else {
      return Err(format!("missing {PROBE_START} marker for probe {idx}: {sql}").into());
    };
    rest = &rest[start_pos + start_line.len()..];

    let (rows, after_prefix) = if let Some(after) = rest.strip_prefix(&state_prefix) {
      ("", after)
    } else if let Some(pos) = rest.find(&state_nl_prefix) {
      (&rest[..pos + 1], &rest[pos + state_nl_prefix.len()..])
    } else {
      return Err(format!("missing {PROBE_STATE} marker for probe {idx}: {sql}").into());
    };

    let (code_line, tail) = after_prefix.split_once('\n').unwrap_or((after_prefix, ""));
    let code = code_line.trim();
    if code.len() != 5 || !code.bytes().all(|b| b.is_ascii_alphanumeric()) {
      return Err(format!("unexpected SQLSTATE {code:?} for probe {idx}: {sql}").into());
    }
    rest = tail;
    out.push(format!("{rows}#{code}"));
  }

  Ok(out)
}

/// Wraps one parent-owned pipe descriptor reported by `proc_spawn` in a file.
fn pipe_file(fd: RawFd) -> File {
  // SAFETY: `proc_spawn` returns the sole parent-owned pipe descriptor for
  // `StdioMode::Pipe`, so this file takes ownership of it and closes it once.
  unsafe { File::from_raw_fd(fd) }
}

fn run_pg_container_probes(container: &OsStr) -> Result<Vec<String>, Box<dyn error::Error>> {
  let script = build_pg_probe_script()?;
  Runtime::new()?.block_on(Box::pin(async {
    let mut raw_args: Vec<&OsStr> = vec![OsStr::new("exec"), OsStr::new("-i")];
    for key in ["ANYDB_PG_USER", "ANYDB_PG_DB", "PGPASSWORD"] {
      if env::var_os(key).is_some() {
        raw_args.push(OsStr::new("-e"));
        raw_args.push(OsStr::new(key));
      }
    }
    raw_args.push(container);
    for arg in [
      "sh",
      "-c",
      r#"PGPASSWORD="${PGPASSWORD:-${POSTGRES_PASSWORD:-}}" exec psql -X -q -w -tA -v ON_ERROR_STOP=0 -v VERBOSITY=verbose -U "${ANYDB_PG_USER:-${POSTGRES_USER:-postgres}}" -d "${ANYDB_PG_DB:-${POSTGRES_DB:-postgres}}""#,
    ] {
      raw_args.push(OsStr::new(arg));
    }

    let arg_view_li = raw_args
      .iter()
      .map(|arg| Path::new(arg).into())
      .collect::<Vec<_>>();
    let opt = SpawnOpt::new()
      .with_arg_li(&arg_view_li)
      .with_stdin(StdioMode::Pipe)
      .with_stdout(StdioMode::Pipe)
      .with_stderr(StdioMode::Pipe);
    let spawned = current_driver().proc_spawn(Path::new("docker").into(), &opt, &[])?;
    let pid = spawned.pid;
    let stdin = spawned.stdin.map(pipe_file);
    let stdout = spawned.stdout.map(pipe_file);
    let stderr = spawned.stderr.map(pipe_file);

    let script_bytes = script.into_bytes();
    let write = spawn_blocking(move || -> io::Result<()> {
      let Some(mut stdin) = stdin else {
        return Ok(());
      };
      stdin.write_all(&script_bytes)?;
      stdin.flush()?;
      // Drop the write end so docker sees EOF after the script is consumed.
      drop(stdin);
      Ok(())
    });
    let read_stdout = spawn_blocking(move || -> io::Result<Vec<u8>> {
      let mut buf = Vec::new();
      if let Some(mut stdout) = stdout {
        stdout.read_to_end(&mut buf)?;
      }
      Ok(buf)
    });
    let read_stderr = spawn_blocking(move || -> io::Result<Vec<u8>> {
      let mut buf = Vec::new();
      if let Some(mut stderr) = stderr {
        stderr.read_to_end(&mut buf)?;
      }
      Ok(buf)
    });

    let ((write_res, stdout_res), stderr_res) =
      join(join(write, read_stdout), read_stderr).await;
    let status = wait_proc_exit(pid).await?;
    if status != ProcExitStatus::Exited(0) {
      let stderr = stderr_res??;
      let stderr = String::from_utf8_lossy(&stderr);
      return Err(format!("docker exec psql exited with {status:?}: {}", stderr.trim()).into());
    }
    write_res??;
    let stdout = stdout_res??;
    parse_pg_probe_stdout(str::from_utf8(&stdout)?)
  }))
}
