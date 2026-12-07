//! Row synthesis for object-level dictionary views.

use super::{
  DUAL_NAME, DUAL_OBJECT_ID, DUAL_OWNER, DictCatalog, DictObject, DictObjectKind, DictRow,
  DictRowList, DictSession, DictUser, model::id_i64,
};
use crate::view::ViewFamily;

/// Columns of `*_VIEWS`.
const VIEW_COL_LI: &[&str] = &[
  "OWNER",
  "VIEW_NAME",
  "TEXT_LENGTH",
  "TEXT",
  "TYPE_TEXT_LENGTH",
  "TYPE_TEXT",
  "OID_TEXT_LENGTH",
  "OID_TEXT",
  "VIEW_TYPE_OWNER",
  "VIEW_TYPE",
  "SUPERVIEW_NAME",
  "EDITIONING_VIEW",
  "READ_ONLY",
  "CONTAINER_DATA",
  "BEQUEATH",
  "ORIGIN_CON_ID",
  "DEFAULT_COLLATION",
  "CONTAINERS_DEFAULT",
  "CONTAINER_MAP",
  "EXTENDABLE_COLUMN",
  "EXTERNAL",
  "HAS_SENSITIVE_COLUMN",
  "ADMITTANCE",
];

/// Columns of `*_SEQUENCES`.
const SEQUENCE_COL_LI: &[&str] = &[
  "SEQUENCE_OWNER",
  "SEQUENCE_NAME",
  "MIN_VALUE",
  "MAX_VALUE",
  "INCREMENT_BY",
  "CYCLE_FLAG",
  "ORDER_FLAG",
  "CACHE_SIZE",
  "LAST_NUMBER",
  "SCALE_FLAG",
  "EXTEND_FLAG",
  "SHARDED_FLAG",
  "SESSION_FLAG",
  "KEEP_VALUE",
  "ORIGIN_CON_ID",
];

/// Columns of `*_SYNONYMS`.
const SYNONYM_COL_LI: &[&str] = &[
  "OWNER",
  "SYNONYM_NAME",
  "TABLE_OWNER",
  "TABLE_NAME",
  "DB_LINK",
  "ORIGIN_CON_ID",
];

/// Columns of `*_OBJECTS`.
const OBJECT_COL_LI: &[&str] = &[
  "OWNER",
  "OBJECT_NAME",
  "SUBOBJECT_NAME",
  "OBJECT_ID",
  "DATA_OBJECT_ID",
  "OBJECT_TYPE",
  "CREATED",
  "LAST_DDL_TIME",
  "TIMESTAMP",
  "STATUS",
  "TEMPORARY",
  "GENERATED",
  "SECONDARY",
  "NAMESPACE",
  "EDITION_NAME",
  "SHARING",
  "EDITIONABLE",
  "ORACLE_MAINTAINED",
  "APPLICATION",
  "DEFAULT_COLLATION",
  "DUPLICATE",
  "SHARDED",
  "CREATED_APPID",
  "CREATED_VSNID",
  "APPLICATION_ROOT",
  "APPLICATION_ROOT_VERSION",
  "APPLICATION_PATCH_VERSION",
  "IMPORTANT",
];

/// Columns of `ALL_USERS`, which intentionally excludes account attributes
/// reserved for `USER_USERS` and `DBA_USERS`.
const ALL_USER_COL_LI: &[&str] = &[
  "USERNAME",
  "USER_ID",
  "CREATED",
  "COMMON",
  "ORACLE_MAINTAINED",
  "INHERITED",
  "DEFAULT_COLLATION",
  "ORPHANED_ENTRIES",
];

/// Columns of `USER_USERS`.
const USER_USER_COL_LI: &[&str] = &[
  "USERNAME",
  "USER_ID",
  "ACCOUNT_STATUS",
  "LOCK_DATE",
  "EXPIRY_DATE",
  "DEFAULT_TABLESPACE",
  "TEMPORARY_TABLESPACE",
  "CREATED",
  "INITIAL_RSRC_CONSUMER_GROUP",
  "EXTERNAL_NAME",
  "PASSWORD_VERSIONS",
  "EDITIONS_ENABLED",
  "COMMON",
  "ORACLE_MAINTAINED",
  "INHERITED",
  "DEFAULT_COLLATION",
  "ORPHANED_ENTRIES",
];

/// Columns of `DBA_USERS`.
const DBA_USER_COL_LI: &[&str] = &[
  "USERNAME",
  "USER_ID",
  "ACCOUNT_STATUS",
  "LOCK_DATE",
  "EXPIRY_DATE",
  "DEFAULT_TABLESPACE",
  "TEMPORARY_TABLESPACE",
  "CREATED",
  "PROFILE",
  "INITIAL_RSRC_CONSUMER_GROUP",
  "EXTERNAL_NAME",
  "PASSWORD_VERSIONS",
  "EDITIONS_ENABLED",
  "COMMON",
  "ORACLE_MAINTAINED",
  "INHERITED",
  "DEFAULT_COLLATION",
  "ORPHANED_ENTRIES",
];

/// Columns of `*_SOURCE`.
const SOURCE_COL_LI: &[&str] = &["OWNER", "NAME", "TYPE", "LINE", "TEXT", "ORIGIN_CON_ID"];

/// Columns of `*_TRIGGERS`.
const TRIGGER_COL_LI: &[&str] = &[
  "OWNER",
  "TRIGGER_NAME",
  "TRIGGER_TYPE",
  "TRIGGERING_EVENT",
  "TABLE_OWNER",
  "BASE_OBJECT_TYPE",
  "TABLE_NAME",
  "COLUMN_NAME",
  "REFERENCING_NAMES",
  "WHEN_CLAUSE",
  "STATUS",
  "DESCRIPTION",
  "TRIGGER_BODY",
  "ACTION_TYPE",
  "TRIGGER_ORDERING",
  "TRIGGER_LIST",
  "TRIGGERING_USER",
  "TRIGGERING_USER_LIST",
  "BEFORE_EVENT_OWNER",
  "BEFORE_EVENT_LIST",
  "AFTER_EVENT_OWNER",
  "AFTER_EVENT_LIST",
  "INSTEAD_OF_EVENT_OWNER",
  "INSTEAD_OF_EVENT_LIST",
  "FIRE_ONCE",
  "APPLY_SERVER_ONLY",
  "SETTINGS",
  "ORI_TRIGGER_NAME",
  "ORI_OWNER",
  "ORI_CONTAINER",
  "ORI_CON_ID",
  "STATUS_CHANGE_DATE",
  "ACTION_ORIENTATION",
  "FOLLOWS_TRIGGER_LIST",
  "PRETTY_DESCRIPTION",
];

/// Synthesizes `*_VIEWS`.
pub(crate) fn view_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .object_li
    .iter()
    .filter(|object| object.kind == DictObjectKind::View)
    .filter(|object| cat.object_visible(object, family, session))
    .map(|object| {
      let owner = cat.owner_name(session.tenant_id, session.db_id, object.schema_id);
      let text = object
        .source_li
        .iter()
        .map(|line| line.text.as_str())
        .collect::<Vec<_>>()
        .join("\n");
      DictRow::new()
        .null_li(VIEW_COL_LI)
        .text("OWNER", owner)
        .text("VIEW_NAME", object.name.as_str())
        .int("TEXT_LENGTH", i64::try_from(text.len()).unwrap_or(i64::MAX))
        .owned("TEXT", text)
        .text("EDITIONING_VIEW", "N")
        .text("READ_ONLY", "N")
        .text("CONTAINER_DATA", "NO")
        .text("BEQUEATH", "DEFINER")
        .int("ORIGIN_CON_ID", id_i64(session.db_id.get()))
        .text("CONTAINERS_DEFAULT", "NO")
        .text("CONTAINER_MAP", "NO")
        .text("EXTENDABLE_COLUMN", "NO")
        .text("EXTERNAL", "NO")
        .text("HAS_SENSITIVE_COLUMN", "NO")
        .text("ADMITTANCE", "NO")
    })
    .collect()
}

/// Synthesizes `*_SEQUENCES`.
pub(crate) fn sequence_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .object_li
    .iter()
    .filter(|object| object.kind == DictObjectKind::Sequence)
    .filter(|object| cat.object_visible(object, family, session))
    .map(|object| {
      let owner = cat.owner_name(session.tenant_id, session.db_id, object.schema_id);
      let seq = object.sequence.clone().unwrap_or_default();
      DictRow::new()
        .null_li(SEQUENCE_COL_LI)
        .text("SEQUENCE_OWNER", owner)
        .text("SEQUENCE_NAME", object.name.as_str())
        .int("MIN_VALUE", seq.min_value)
        .int("MAX_VALUE", seq.max_value)
        .int("INCREMENT_BY", seq.increment_by)
        .text("CYCLE_FLAG", if seq.cycle { "Y" } else { "N" })
        .text("ORDER_FLAG", "N")
        .int("CACHE_SIZE", seq.cache_size)
        .int("LAST_NUMBER", seq.last_number)
        .text("SCALE_FLAG", "N")
        .text("EXTEND_FLAG", "N")
        .text("SHARDED_FLAG", "N")
        .text("SESSION_FLAG", "N")
        .text("KEEP_VALUE", "N")
        .int("ORIGIN_CON_ID", id_i64(session.db_id.get()))
    })
    .collect()
}

/// Synthesizes `*_SYNONYMS`.
pub(crate) fn synonym_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .synonym_li
    .iter()
    .filter(|synonym| cat.synonym_visible(synonym, family, session))
    .map(|synonym| {
      let owner = cat.owner_name(session.tenant_id, session.db_id, synonym.schema_id);
      DictRow::new()
        .null_li(SYNONYM_COL_LI)
        .text("OWNER", owner)
        .text("SYNONYM_NAME", synonym.name.as_str())
        .text("TABLE_OWNER", synonym.table_owner.as_str())
        .text("TABLE_NAME", synonym.table_name.as_str())
        .text_opt("DB_LINK", synonym.db_link.as_deref())
        .int("ORIGIN_CON_ID", id_i64(session.db_id.get()))
    })
    .collect()
}

/// Synthesizes `*_OBJECTS` across tables, objects and synonyms.
pub(crate) fn object_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  let mut row_li = Vec::new();
  for table in cat
    .table_li
    .iter()
    .filter(|table| cat.table_visible(table, family, session))
  {
    let owner = cat.owner_name(session.tenant_id, session.db_id, table.schema_id);
    let object_id = id_i64(table.table_id.get());
    row_li.push(
      DictRow::new()
        .null_li(OBJECT_COL_LI)
        .text("OWNER", owner)
        .text("OBJECT_NAME", table.name.as_str())
        .int("OBJECT_ID", object_id)
        .int("DATA_OBJECT_ID", object_id)
        .text("OBJECT_TYPE", "TABLE")
        .text("STATUS", "VALID")
        .text("TEMPORARY", if table.temporary { "Y" } else { "N" })
        .text("GENERATED", "N")
        .text("SECONDARY", "N")
        .int("NAMESPACE", 1)
        .text("SHARING", "NONE")
        .text("EDITIONABLE", "N")
        .text("ORACLE_MAINTAINED", "N")
        .text("DUPLICATE", "N")
        .text("SHARDED", "N")
        .text("IMPORTANT", "N"),
    );
    for index in &table.index_li {
      let index_id = id_i64(index.index_id);
      row_li.push(
        DictRow::new()
          .null_li(OBJECT_COL_LI)
          .text("OWNER", owner)
          .text("OBJECT_NAME", index.name.as_str())
          .int("OBJECT_ID", index_id)
          .int("DATA_OBJECT_ID", index_id)
          .text("OBJECT_TYPE", "INDEX")
          .text("STATUS", "VALID")
          .text("TEMPORARY", "N")
          .text("GENERATED", "N")
          .text("SECONDARY", "N")
          .int("NAMESPACE", 4)
          .text("SHARING", "NONE")
          .text("EDITIONABLE", "N")
          .text("ORACLE_MAINTAINED", "N")
          .text("DUPLICATE", "N")
          .text("SHARDED", "N")
          .text("IMPORTANT", "N"),
      );
    }
  }
  if matches!(family, ViewFamily::All | ViewFamily::Dba) {
    row_li.push(dual_object_row());
  }
  for object in cat
    .object_li
    .iter()
    .filter(|object| cat.object_visible(object, family, session))
  {
    row_li.push(object_dictionary_row(cat, object, session));
  }
  for synonym in cat
    .synonym_li
    .iter()
    .filter(|synonym| cat.synonym_visible(synonym, family, session))
  {
    let owner = cat.owner_name(session.tenant_id, session.db_id, synonym.schema_id);
    row_li.push(
      DictRow::new()
        .null_li(OBJECT_COL_LI)
        .text("OWNER", owner)
        .text("OBJECT_NAME", synonym.name.as_str())
        .int("OBJECT_ID", id_i64(synonym.object_id))
        .text("OBJECT_TYPE", "SYNONYM")
        .text("STATUS", "VALID")
        .text("TEMPORARY", "N")
        .text("GENERATED", "N")
        .text("SECONDARY", "N")
        .int("NAMESPACE", 1)
        .text("SHARING", "NONE")
        .text("EDITIONABLE", "N")
        .text("ORACLE_MAINTAINED", "N")
        .text("DUPLICATE", "N")
        .text("SHARDED", "N")
        .text("IMPORTANT", "N"),
    );
  }
  row_li
}

/// One synthesized `SYS.DUAL` row for `*_OBJECTS`.
fn dual_object_row() -> DictRow<'static> {
  DictRow::new()
    .null_li(OBJECT_COL_LI)
    .text("OWNER", DUAL_OWNER)
    .text("OBJECT_NAME", DUAL_NAME)
    .int("OBJECT_ID", id_i64(DUAL_OBJECT_ID))
    .int("DATA_OBJECT_ID", id_i64(DUAL_OBJECT_ID))
    .text("OBJECT_TYPE", "TABLE")
    .text("STATUS", "VALID")
    .text("TEMPORARY", "N")
    .text("GENERATED", "N")
    .text("SECONDARY", "N")
    .int("NAMESPACE", 1)
    .text("SHARING", "NONE")
    .text("EDITIONABLE", "N")
    .text("ORACLE_MAINTAINED", "Y")
    .text("DUPLICATE", "N")
    .text("SHARDED", "N")
    .text("IMPORTANT", "N")
}

/// Builds one `*_OBJECTS` row for a view, sequence or trigger.
fn object_dictionary_row<'a>(
  cat: &'a DictCatalog,
  object: &'a DictObject,
  session: &DictSession,
) -> DictRow<'a> {
  let owner = cat.owner_name(session.tenant_id, session.db_id, object.schema_id);
  DictRow::new()
    .null_li(OBJECT_COL_LI)
    .text("OWNER", owner)
    .text("OBJECT_NAME", object.name.as_str())
    .int("OBJECT_ID", id_i64(object.object_id))
    .text("OBJECT_TYPE", object.kind.name())
    .text("STATUS", object.status)
    .text("TEMPORARY", "N")
    .text("GENERATED", "N")
    .text("SECONDARY", "N")
    .int("NAMESPACE", object_namespace(object.kind))
    .text("SHARING", "NONE")
    .text("EDITIONABLE", "N")
    .text("ORACLE_MAINTAINED", "N")
    .text("DUPLICATE", "N")
    .text("SHARDED", "N")
    .text("IMPORTANT", "N")
}

/// Oracle namespace number for one object family.
fn object_namespace(kind: DictObjectKind) -> i64 {
  match kind {
    DictObjectKind::Table | DictObjectKind::View => 1,
    DictObjectKind::Sequence => 6,
    DictObjectKind::Trigger => 5,
  }
}

/// Builds one `*_USERS` row with the columns of its visibility family.
fn user_dictionary_row<'a>(user: &'a DictUser, family: ViewFamily) -> DictRow<'a> {
  let col_li = match family {
    ViewFamily::User => USER_USER_COL_LI,
    ViewFamily::All => ALL_USER_COL_LI,
    ViewFamily::Dba => DBA_USER_COL_LI,
  };
  let mut row = DictRow::new()
    .null_li(col_li)
    .text("USERNAME", user.name.as_str())
    .int("USER_ID", id_i64(user.schema_id.get()))
    .text("ORACLE_MAINTAINED", "N")
    .text("INHERITED", "NO")
    .text("COMMON", "NO")
    .text("ORPHANED_ENTRIES", "NO");
  if family != ViewFamily::All {
    row = row
      .text("ACCOUNT_STATUS", "OPEN")
      .text("DEFAULT_TABLESPACE", "USERS")
      .text("TEMPORARY_TABLESPACE", "TEMP")
      .text("PASSWORD_VERSIONS", "11G 12C")
      .text("EDITIONS_ENABLED", "Y");
  }
  if family == ViewFamily::Dba {
    row = row.text("PROFILE", "DEFAULT");
  }
  row
}

/// Synthesizes `*_USERS`.
pub(crate) fn user_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .user_li
    .iter()
    .filter(|user| cat.user_visible(user, family, session))
    .map(|user| user_dictionary_row(user, family))
    .collect()
}

/// Synthesizes `*_SOURCE` for stored PL/SQL objects.
pub(crate) fn source_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  let mut row_li = Vec::new();
  for object in cat
    .object_li
    .iter()
    .filter(|object| object.kind == DictObjectKind::Trigger)
    .filter(|object| cat.object_visible(object, family, session))
  {
    let owner = cat.owner_name(session.tenant_id, session.db_id, object.schema_id);
    for line in &object.source_li {
      row_li.push(
        DictRow::new()
          .null_li(SOURCE_COL_LI)
          .text("OWNER", owner)
          .text("NAME", object.name.as_str())
          .text("TYPE", object.kind.name())
          .int("LINE", i64::from(line.line))
          .text("TEXT", line.text.as_str())
          .int("ORIGIN_CON_ID", id_i64(session.db_id.get())),
      );
    }
  }
  row_li
}

/// Synthesizes `*_TRIGGERS`.
pub(crate) fn trigger_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .object_li
    .iter()
    .filter(|object| object.kind == DictObjectKind::Trigger)
    .filter(|object| cat.object_visible(object, family, session))
    .map(|object| {
      let owner = cat.owner_name(session.tenant_id, session.db_id, object.schema_id);
      let trigger = object.trigger.as_ref();
      DictRow::new()
        .null_li(TRIGGER_COL_LI)
        .text("OWNER", owner)
        .text("TRIGGER_NAME", object.name.as_str())
        .text(
          "TRIGGER_TYPE",
          trigger.map_or("BEFORE EACH ROW", |trigger| trigger.trigger_type.as_str()),
        )
        .text(
          "TRIGGERING_EVENT",
          trigger.map_or("INSERT OR UPDATE OR DELETE", |trigger| {
            trigger.triggering_event.as_str()
          }),
        )
        .text_opt(
          "TABLE_OWNER",
          trigger.and_then(|trigger| trigger.table_owner.as_deref()),
        )
        .text("BASE_OBJECT_TYPE", "TABLE")
        .text_opt(
          "TABLE_NAME",
          trigger.and_then(|trigger| trigger.table_name.as_deref()),
        )
        .text(
          "STATUS",
          trigger.map_or(object.status, |trigger| trigger.status.as_str()),
        )
        .text_opt(
          "TRIGGER_BODY",
          trigger.and_then(|trigger| trigger.body.as_deref()),
        )
        .text("ACTION_TYPE", "PL/SQL")
        .text(
          "FIRE_ONCE",
          if trigger.is_some_and(|trigger| trigger.fire_once) {
            "YES"
          } else {
            "NO"
          },
        )
        .int("ORIGIN_CON_ID", id_i64(session.db_id.get()))
    })
    .collect()
}
