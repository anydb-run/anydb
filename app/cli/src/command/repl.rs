//! Logical replication inspection and table sync verification.

use std::io::Write;

use anydb_pg_proto::quote_ident;
use anydb_spi_type::SqlType;
use clap_args::clap::ArgMatches;

use super::{connect, number, query_and_write, subcommand, text, text_li, write_set};
use crate::{
  cfg::{DEFAULT_CHUNK, GlobalCfg, Target, split_user_org},
  error::{Error, Result},
  format::ResultSet,
  sql::{quote_literal, quote_qualified},
  wire::{ClientCfg, PgClient},
};

/// Runs one replication subcommand.
pub async fn run<W: Write>(
  sub: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let (kind, matches) = subcommand(sub)?;
  match kind {
    "pub-list" => {
      let mut client = connect(cfg, target).await?;
      let result = query_and_write(
        &mut client,
        cfg,
        "SELECT oid, pubname, puballtables, pubinsert, pubupdate, pubdelete, \
         pubtruncate, pubviaroot FROM pg_publication ORDER BY pubname",
        out,
      )
      .await;
      client.close().await;
      result
    }
    "sub-list" => {
      let mut client = connect(cfg, target).await?;
      let result = query_and_write(
        &mut client,
        cfg,
        "SELECT oid, subname, subenabled, subslotname, subpublications \
         FROM pg_subscription ORDER BY subname",
        out,
      )
      .await;
      client.close().await;
      result
    }
    "slot-status" => {
      let mut client = connect(cfg, target).await?;
      let result = query_and_write(
        &mut client,
        cfg,
        "SELECT slot_name, plugin, slot_type, database, active, active_pid, \
         restart_lsn, confirmed_flush_lsn FROM pg_replication_slots \
         ORDER BY slot_name",
        out,
      )
      .await;
      client.close().await;
      result
    }
    "verify-sync" => verify(matches, cfg, target, out).await,
    other => Err(Error::Invalid(format!("unknown repl subcommand `{other}`"))),
  }
}

async fn verify<W: Write>(
  matches: &ArgMatches,
  cfg: &GlobalCfg,
  target: &Target,
  out: &mut W,
) -> Result<()> {
  let table_li = split_li(text_li(matches, "table"));
  if table_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "verify-sync needs at least one --table",
    )));
  }
  let pk_li = {
    let raw = split_li(text_li(matches, "pk"));
    if raw.is_empty() {
      vec![String::from("id")]
    } else {
      raw
    }
  };
  let ctx = VerifyCtx {
    table_li: &table_li,
    pk_li: &pk_li,
    chunk: number(matches, "chunk")?.unwrap_or(DEFAULT_CHUNK).max(1),
  };
  // Validate the target flags before either connection is opened.
  let target_cfg = target_cfg(matches, cfg, target)?;
  let mut source = connect(cfg, target).await?;
  let result = match PgClient::connect(&target_cfg).await {
    Ok(mut replica) => {
      let result = compare_pair(&mut source, &mut replica, &ctx, cfg, out).await;
      replica.close().await;
      result
    }
    Err(error) => Err(error),
  };
  source.close().await;
  result
}

/// Tables, key columns and page size shared by every comparison.
struct VerifyCtx<'a> {
  /// Relations to compare.
  table_li: &'a [String],
  /// Primary-key columns used as the keyset cursor.
  pk_li: &'a [String],
  /// Rows per comparison page.
  chunk: u64,
}

async fn compare_pair<W: Write>(
  source: &mut PgClient,
  replica: &mut PgClient,
  ctx: &VerifyCtx<'_>,
  cfg: &GlobalCfg,
  out: &mut W,
) -> Result<()> {
  let mut row_li = Vec::with_capacity(ctx.table_li.len());
  let mut failed = false;
  for table in ctx.table_li {
    let outcome = compare_table(source, replica, table, ctx.pk_li, ctx.chunk).await?;
    if !outcome.same {
      failed = true;
    }
    row_li.push(vec![
      Some(table.clone()),
      Some(String::from(if outcome.same {
        "match"
      } else {
        "mismatch"
      })),
      Some(outcome.source_checked.to_string()),
      Some(outcome.target_checked.to_string()),
      Some(outcome.detail),
    ]);
  }

  let set = ResultSet::from_typed(
    &[
      ("table", SqlType::Text),
      ("status", SqlType::Text),
      ("source_checked", SqlType::Int8),
      ("target_checked", SqlType::Int8),
      ("detail", SqlType::Text),
    ],
    row_li,
  );
  write_set(out, cfg.format, &set)?;
  if failed {
    Err(Error::SyncMismatch(String::from(
      "at least one table differs between source and target",
    )))
  } else {
    Ok(())
  }
}

/// Opens one read-only repeatable-read snapshot on both sides, compares the
/// table and always rolls back so all pages share one MVCC snapshot.
async fn compare_table(
  source: &mut PgClient,
  target: &mut PgClient,
  table: &str,
  pk_li: &[String],
  chunk: u64,
) -> Result<Outcome> {
  const BEGIN: &str = "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY";
  source.execute(BEGIN).await?;
  if let Err(error) = target.execute(BEGIN).await {
    return Err(match source.execute("ROLLBACK").await {
      Ok(_) => error,
      Err(rb_err) => attach_rollback_error(error, &[("source", rb_err)]),
    });
  }
  let outcome = compare(source, target, table, pk_li, chunk).await;
  let source_rb = source.execute("ROLLBACK").await;
  let target_rb = target.execute("ROLLBACK").await;
  match outcome {
    Ok(value) => {
      finish_rollbacks(source_rb, target_rb)?;
      Ok(value)
    }
    Err(error) => {
      let mut rb_errs = Vec::new();
      if let Err(err) = source_rb {
        rb_errs.push(("source", err));
      }
      if let Err(err) = target_rb {
        rb_errs.push(("target", err));
      }
      if rb_errs.is_empty() {
        Err(error)
      } else {
        Err(attach_rollback_error(error, &rb_errs))
      }
    }
  }
}

fn finish_rollbacks(
  source_rb: Result<Option<String>>,
  target_rb: Result<Option<String>>,
) -> Result<()> {
  match (source_rb, target_rb) {
    (Ok(_), Ok(_)) => Ok(()),
    (Err(err), Ok(_)) => Err(err),
    (Ok(_), Err(err)) => Err(err),
    (Err(src_err), Err(tgt_err)) => Err(attach_rollback_error(src_err, &[("target", tgt_err)])),
  }
}

fn attach_rollback_error(primary: Error, rb_errs: &[(&str, Error)]) -> Error {
  let rb_detail = rb_errs
    .iter()
    .map(|(side, err)| format!("{side} rollback failed: {err}"))
    .collect::<Vec<_>>()
    .join("; ");
  match primary {
    Error::Server(mut server) => {
      server.detail = Some(match server.detail.take() {
        Some(existing) if !existing.is_empty() => format!("{existing}; {rb_detail}"),
        _ => rb_detail,
      });
      Error::Server(server)
    }
    Error::SyncMismatch(msg) => Error::SyncMismatch(format!("{msg}; {rb_detail}")),
    Error::Wire(msg) => Error::Wire(format!("{msg}; {rb_detail}")),
    Error::Invalid(msg) => Error::Invalid(format!("{msg}; {rb_detail}")),
    Error::Connect(msg) => Error::Connect(format!("{msg}; {rb_detail}")),
    other => Error::Wire(format!("{other}; {rb_detail}")),
  }
}

fn target_cfg(matches: &ArgMatches, cfg: &GlobalCfg, target: &Target) -> Result<ClientCfg> {
  let mut client_cfg = ClientCfg::from_target(target, cfg);
  if let Some(value) = text(matches, "target-host") {
    client_cfg.host = value;
  }
  if let Some(value) = text(matches, "target-port") {
    client_cfg.port = value
      .parse::<u16>()
      .map_err(|_| Error::Invalid(format!("invalid target port `{value}`")))?;
  }
  let target_org = text(matches, "target-org");
  if let Some(value) = text(matches, "target-user") {
    // A compound target role carries its own org, so an inherited --org
    // must not override it.
    if target_org.is_none() && split_user_org(&value).1.is_some() {
      client_cfg.org = None;
    }
    client_cfg.user = value;
  }
  if let Some(value) = text(matches, "target-password") {
    client_cfg.password = value;
  }
  if let Some(value) = text(matches, "target-database") {
    client_cfg.database = Some(value);
  }
  if let Some(value) = target_org {
    client_cfg.org = Some(value);
  }
  Ok(client_cfg)
}

/// Comparison outcome of one table.
struct Outcome {
  /// Whether every chunk matched.
  same: bool,
  /// Rows checked on the source.
  source_checked: u64,
  /// Rows checked on the target.
  target_checked: u64,
  /// First difference or the final row count.
  detail: String,
}

async fn compare(
  source: &mut PgClient,
  target: &mut PgClient,
  table: &str,
  pk_li: &[String],
  chunk: u64,
) -> Result<Outcome> {
  let mut source_cursor: Option<Vec<Option<String>>> = None;
  let mut target_cursor: Option<Vec<Option<String>>> = None;
  let mut source_checked = 0_u64;
  let mut target_checked = 0_u64;
  loop {
    let source_sql = page_sql(table, pk_li, chunk, source_cursor.as_deref());
    let target_sql = page_sql(table, pk_li, chunk, target_cursor.as_deref());
    let source_page = source.hash_page(&source_sql, pk_li).await?;
    let target_page = target.hash_page(&target_sql, pk_li).await?;
    let source_cnt = source_page.row_cnt;
    let target_cnt = target_page.row_cnt;
    if source_cnt == 0 && target_cnt == 0 {
      break;
    }
    source_checked += source_cnt;
    target_checked += target_cnt;
    if source_cnt != target_cnt {
      return Ok(Outcome {
        same: false,
        source_checked,
        target_checked,
        detail: format!("row count differs after {source_checked} source rows"),
      });
    }
    if source_page.hash != target_page.hash {
      return Ok(Outcome {
        same: false,
        source_checked,
        target_checked,
        detail: format!("content differs after {source_checked} rows"),
      });
    }
    if source_cnt < chunk {
      break;
    }
    source_cursor = source_page.last_pk_li;
    target_cursor = target_page.last_pk_li;
    if source_cursor.is_none() || target_cursor.is_none() {
      return Err(Error::SyncMismatch(String::from(
        "keyset cursor is missing despite a full page",
      )));
    }
  }
  Ok(Outcome {
    same: true,
    source_checked,
    target_checked,
    detail: format!("{source_checked} rows matched"),
  })
}

/// Builds one keyset page statement.
pub fn page_sql(
  table: &str,
  pk_li: &[String],
  chunk: u64,
  cursor: Option<&[Option<String>]>,
) -> String {
  let order = pk_li
    .iter()
    .map(|column| quote_ident(column))
    .collect::<Vec<_>>()
    .join(", ");
  let mut sql = format!("SELECT * FROM {}", quote_qualified(table));
  if let Some(value_li) = cursor {
    let column_text = key_tuple(pk_li, |column: &String| quote_ident(column));
    let value_text = key_tuple(value_li, key_literal);
    sql.push_str(&format!(" WHERE {column_text} > {value_text}"));
  }
  sql.push_str(&format!(" ORDER BY {order} LIMIT {chunk}"));
  sql
}

fn key_tuple<T>(item_li: &[T], render: impl Fn(&T) -> String) -> String {
  if item_li.len() == 1 {
    return item_li.first().map_or_else(String::new, render);
  }
  format!(
    "({})",
    item_li.iter().map(render).collect::<Vec<_>>().join(", ")
  )
}

fn key_literal(value: &Option<String>) -> String {
  value
    .as_deref()
    .map_or_else(|| String::from("NULL"), quote_literal)
}

fn split_li(value_li: Vec<String>) -> Vec<String> {
  let mut out = Vec::with_capacity(value_li.len());
  for value in value_li {
    for part in value.split(',') {
      let part = part.trim();
      if !part.is_empty() {
        out.push(String::from(part));
      }
    }
  }
  out
}
