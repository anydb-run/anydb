//! `mysql` and `performance_schema` rows.

use anydb_base::PrivFlag;

use super::{
  DictCatalog, DictGrant, DictRow, DictScope, DictSession, DictUser, DictValue, priv_name_li, text,
};

/// Renders one `mysql` relation.
pub(super) fn render_mysql(
  catalog: &DictCatalog<'_>,
  name: &str,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  match name {
    "user" => user_row_li(catalog, session),
    "global_priv" => global_priv_row_li(catalog, session),
    "db" => db_row_li(catalog, session),
    "tables_priv" => tables_priv_row_li(catalog, session),
    "columns_priv" => Vec::new(),
    "proc" => Vec::new(),
    "time_zone_name" => time_zone_name_row_li(),
    _ => Vec::new(),
  }
}

/// Renders one `performance_schema` relation.
pub(super) fn render_performance(
  catalog: &DictCatalog<'_>,
  name: &str,
  session: &DictSession<'_>,
) -> Vec<DictRow> {
  match name {
    "session_variables" | "global_variables" => session
      .var_li
      .iter()
      .map(|var| vec![text(&var.name), text(&var.value)])
      .collect(),
    "threads" => thread_row_li(session),
    "events_statements_summary_by_digest" | "events_statements_summary_global_by_event_name" => {
      Vec::new()
    }
    _ => {
      let _ = catalog;
      Vec::new()
    }
  }
}

/// Renders `mysql.user`.
fn user_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .user_li
    .iter()
    .filter(|user| catalog.user_visible(user, session))
    .map(|user| {
      vec![
        text(&user.host),
        text(&user.name),
        text(&user.authentication),
        text(&user.plugin),
        text(&user.authentication),
        yes_no(user.global_priv.contains(PrivFlag::SELECT)),
        yes_no(user.global_priv.contains(PrivFlag::INSERT)),
        yes_no(user.global_priv.contains(PrivFlag::UPDATE)),
        yes_no(user.global_priv.contains(PrivFlag::DELETE)),
        yes_no(user.global_priv.contains(PrivFlag::CREATE)),
        yes_no(user.global_priv.contains(PrivFlag::TRUNCATE)),
        yes_no(user.grant_option),
        yes_no(user.global_priv.contains(PrivFlag::ALL)),
        yes_no(user.locked),
      ]
    })
    .collect()
}

/// Renders `mysql.global_priv`.
fn global_priv_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  catalog
    .user_li
    .iter()
    .filter(|user| catalog.user_visible(user, session))
    .map(|user| vec![text(&user.host), text(&user.name), text(&priv_json(user))])
    .collect()
}

/// Renders `mysql.db`.
fn db_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for grant in catalog.grant_iter(session) {
    let DictScope::Database(name) = &grant.scope else {
      continue;
    };
    out.push(vec![
      text(&grant.host),
      text(name),
      text(&grant.user),
      yes_no(grant.priv_flag.contains(PrivFlag::SELECT)),
      yes_no(grant.priv_flag.contains(PrivFlag::INSERT)),
      yes_no(grant.priv_flag.contains(PrivFlag::UPDATE)),
      yes_no(grant.priv_flag.contains(PrivFlag::DELETE)),
      yes_no(grant.priv_flag.contains(PrivFlag::CREATE)),
      yes_no(grant.priv_flag.contains(PrivFlag::TRUNCATE)),
      yes_no(grant.grant_option),
    ]);
  }
  out
}

/// Renders `mysql.tables_priv`.
fn tables_priv_row_li(catalog: &DictCatalog<'_>, session: &DictSession<'_>) -> Vec<DictRow> {
  let mut out = Vec::new();
  for grant in catalog.grant_iter(session) {
    let DictScope::Table(database, table) = &grant.scope else {
      continue;
    };
    out.push(vec![
      text(&grant.host),
      text(database),
      text(&grant.user),
      text(table),
      text("root@localhost"),
      text("0000-00-00 00:00:00"),
      text(&table_priv_text(grant)),
      text(""),
    ]);
  }
  out
}

/// Renders `mysql.time_zone_name`.
fn time_zone_name_row_li() -> Vec<DictRow> {
  const ZONE_LI: [&str; 4] = ["SYSTEM", "UTC", "Etc/UTC", "Etc/GMT"];
  ZONE_LI
    .iter()
    .enumerate()
    .map(|(index, name)| {
      vec![
        text(name),
        DictValue::Uint(u64::try_from(index).unwrap_or(u64::MAX)),
      ]
    })
    .collect()
}

/// Renders `performance_schema.threads`.
fn thread_row_li(session: &DictSession<'_>) -> Vec<DictRow> {
  vec![vec![
    DictValue::Uint(session.connection_id),
    text("thread/sql/one_connection"),
    text("FOREGROUND"),
    DictValue::Uint(session.connection_id),
    text(session.user),
    text(session.host),
    text_opt((!session.db_name.is_empty()).then_some(session.db_name)),
    text("Query"),
    DictValue::Int(0),
    DictValue::Null,
    DictValue::Null,
  ]]
}

/// `Y` or `N` spelling of one flag.
fn yes_no(flag: bool) -> DictValue {
  text(if flag { "Y" } else { "N" })
}

/// Textual privilege list of one table grant.
fn table_priv_text(grant: &DictGrant) -> String {
  priv_name_li(grant.priv_flag)
    .into_iter()
    .map(|name| {
      let mut iter = name.chars();
      iter.next().map_or_else(String::new, |first| {
        first.to_uppercase().collect::<String>() + &iter.as_str().to_ascii_lowercase()
      })
    })
    .collect::<Vec<_>>()
    .join(",")
}

/// JSON document MariaDB stores in `mysql.global_priv.Priv`.
fn priv_json(user: &DictUser) -> String {
  let mut access = u64::from(user.global_priv.0);
  if user.grant_option {
    access |= 1 << 20;
  }
  format!("{{\"access\":{access},\"plugin\":\"{}\"}}", user.plugin)
}

/// `text_opt` helper kept local so the mysql renderer has no extra import.
fn text_opt(value: Option<&str>) -> DictValue {
  value.map_or(DictValue::Null, text)
}
