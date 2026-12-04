//! `anydb shell`: the interactive SQL client.

use std::io::{self, Write};

use clap_args::clap::ArgMatches;

use super::{connect, query_and_write, text_li};
use crate::{
  cfg::{GlobalCfg, Target},
  error::Result,
  sql::split_statement,
  wire::PgClient,
};

/// Primary prompt.
const PROMPT: &str = "anydb=> ";
/// Continuation prompt for an unfinished statement.
const CONTINUATION: &str = "anydb-> ";

/// Runs the shell subcommand.
pub async fn run(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut dyn Write,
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

async fn interactive(client: &mut PgClient, cfg: &GlobalCfg, out: &mut dyn Write) -> Result<()> {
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
    if !pending.trim_end().ends_with(';') {
      continue;
    }
    let statement_li = split_statement(&pending);
    pending.clear();
    for statement in statement_li {
      if let Err(error) = query_and_write(client, cfg, &statement, out).await {
        writeln!(out, "error: {error}")?;
        break;
      }
    }
  }
  Ok(())
}
