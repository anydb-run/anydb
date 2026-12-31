//! `anydb shell`: the interactive SQL client.

use std::io::{self, Write};

use clap_args::clap::ArgMatches;

use super::{connect, query_and_write, text_li};
use crate::{
  cfg::{GlobalCfg, Target},
  error::Result,
  sql::{split_statement, split_statement_state},
  wire::PgClient,
};

/// Primary prompt.
const PROMPT: &str = "anydb=> ";
/// Continuation prompt for an unfinished statement.
const CONTINUATION: &str = "anydb-> ";

/// Runs the shell subcommand.
pub async fn run<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let mut client = connect(cfg, target).await?;
  let command_li = text_li(matches, "command");
  if !command_li.is_empty() {
    let mut result = Ok(());
    'outer: for sql in command_li {
      for statement in split_statement(&sql) {
        result = query_and_write(&mut client, cfg, &statement, out).await;
        if result.is_err() {
          break 'outer;
        }
      }
    }
    client.close().await;
    return result;
  }
  let result = interactive(&mut client, cfg, out).await;
  client.close().await;
  result
}

async fn interactive<W: Write>(client: &mut PgClient, cfg: &GlobalCfg, out: &mut W) -> Result<()> {
  let stdin = io::stdin();
  let mut line = String::new();
  let mut pending = String::new();
  loop {
    out.write_all(if pending.is_empty() {
      PROMPT.as_bytes()
    } else {
      CONTINUATION.as_bytes()
    })?;
    out.flush()?;
    line.clear();
    if stdin.read_line(&mut line)? == 0 {
      // Execute whatever the caller already typed instead of discarding it.
      run_pending(client, cfg, out, &pending).await?;
      break;
    }
    let trimmed = line.trim();
    if trimmed.is_empty() {
      continue;
    }
    if pending.is_empty() && matches!(trimmed, "\\q" | "quit" | "exit") {
      break;
    }
    pending.push_str(&line);
    let split = split_statement_state(&pending);
    if !split.complete {
      continue;
    }
    pending.clear();
    for statement in split.statement_li {
      if let Err(error) = query_and_write(client, cfg, &statement, out).await {
        writeln!(out, "error: {error}")?;
        break;
      }
    }
  }
  Ok(())
}

/// Runs every statement left in `pending`, used when stdin reaches EOF.
async fn run_pending<W: Write>(
  client: &mut PgClient,
  cfg: &GlobalCfg,
  out: &mut W,
  pending: &str,
) -> Result<()> {
  if pending.trim().is_empty() {
    return Ok(());
  }
  for statement in split_statement(pending) {
    if let Err(error) = query_and_write(client, cfg, &statement, out).await {
      writeln!(out, "error: {error}")?;
      break;
    }
  }
  Ok(())
}
