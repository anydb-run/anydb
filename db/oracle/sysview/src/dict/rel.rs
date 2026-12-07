//! Row synthesis for relational dictionary views.

use anydb_catalog::ConstraintKind;

use super::{DictCatalog, DictColumn, DictRow, DictRowList, DictSession, DictTable};
use crate::view::ViewFamily;

/// Columns of `*_TABLES`.
const TABLE_COL_LI: &[&str] = &[
  "OWNER",
  "TABLE_NAME",
  "TABLESPACE_NAME",
  "CLUSTER_NAME",
  "IOT_NAME",
  "STATUS",
  "PCT_FREE",
  "PCT_USED",
  "INI_TRANS",
  "MAX_TRANS",
  "INITIAL_EXTENT",
  "NEXT_EXTENT",
  "MIN_EXTENTS",
  "MAX_EXTENTS",
  "PCT_INCREASE",
  "FREELISTS",
  "FREELIST_GROUPS",
  "LOGGING",
  "BACKED_UP",
  "NUM_ROWS",
  "BLOCKS",
  "EMPTY_BLOCKS",
  "AVG_SPACE",
  "CHAIN_CNT",
  "AVG_ROW_LEN",
  "DEGREE",
  "INSTANCES",
  "CACHE",
  "TABLE_LOCK",
  "SAMPLE_SIZE",
  "LAST_ANALYZED",
  "PARTITIONED",
  "IOT_TYPE",
  "TEMPORARY",
  "SECONDARY",
  "NESTED",
  "BUFFER_POOL",
  "FLASH_CACHE",
  "CELL_FLASH_CACHE",
  "ROW_MOVEMENT",
  "GLOBAL_STATS",
  "USER_STATS",
  "DURATION",
  "SKIP_CORRUPT",
  "MONITORING",
  "CLUSTER_OWNER",
  "DEPENDENCIES",
  "COMPRESSION",
  "COMPRESS_FOR",
  "DROPPED",
  "READ_ONLY",
  "SEGMENT_CREATED",
  "RESULT_CACHE",
  "CLUSTERING",
  "ACTIVITY_TRACKING",
  "DML_TIMESTAMP",
  "HAS_IDENTITY",
  "CONTAINER_DATA",
  "INMEMORY",
  "INMEMORY_PRIORITY",
  "INMEMORY_DISTRIBUTE",
  "INMEMORY_COMPRESSION",
  "INMEMORY_DUPLICATE",
  "DEFAULT_COLLATION",
  "DUPLICATED",
  "SHARDED",
  "EXTERNAL",
  "HYBRID",
  "CELLMEMORY",
  "CONTAINERS_DEFAULT",
  "CONTAINER_MAP",
  "EXTENDABLE_COLUMN",
  "HAS_SENSITIVE_COLUMN",
  "ADMITTANCE",
];

/// Columns of `*_TAB_COLUMNS`.
const TAB_COLUMN_COL_LI: &[&str] = &[
  "OWNER",
  "TABLE_NAME",
  "COLUMN_NAME",
  "DATA_TYPE",
  "DATA_TYPE_MOD",
  "DATA_TYPE_OWNER",
  "DATA_LENGTH",
  "DATA_PRECISION",
  "DATA_SCALE",
  "NULLABLE",
  "COLUMN_ID",
  "DEFAULT_LENGTH",
  "DATA_DEFAULT",
  "NUM_DISTINCT",
  "LOW_VALUE",
  "HIGH_VALUE",
  "DENSITY",
  "NUM_NULLS",
  "NUM_BUCKETS",
  "LAST_ANALYZED",
  "SAMPLE_SIZE",
  "CHARACTER_SET_NAME",
  "CHAR_COL_DECL_LENGTH",
  "GLOBAL_STATS",
  "USER_STATS",
  "AVG_COL_LEN",
  "CHAR_LENGTH",
  "CHAR_USED",
  "V80_FMT_IMAGE",
  "DATA_UPGRADED",
  "HIDDEN_COLUMN",
  "VIRTUAL_COLUMN",
  "SEGMENT_COLUMN_ID",
  "INTERNAL_COLUMN_ID",
  "HISTOGRAM",
  "QUALIFIED_COL_NAME",
  "INMEMORY",
  "INMEMORY_PRIORITY",
  "INMEMORY_DISTRIBUTE",
  "INMEMORY_DUPLICATE",
  "INMEMORY_COMPRESSION",
  "DEFAULT_ON_NULL",
  "IDENTITY_COLUMN",
  "EVALUATION_EDITION",
  "UNUSABLE_BEFORE",
  "UNUSABLE_BEGINNING",
  "COLLATION",
  "ORIGIN_CON_ID",
];

/// Columns of `*_TAB_COMMENTS`.
const TAB_COMMENT_COL_LI: &[&str] = &[
  "OWNER",
  "TABLE_NAME",
  "TABLE_TYPE",
  "COMMENTS",
  "ORIGIN_CON_ID",
];

/// Columns of `*_COL_COMMENTS`.
const COL_COMMENT_COL_LI: &[&str] = &[
  "OWNER",
  "TABLE_NAME",
  "COLUMN_NAME",
  "COMMENTS",
  "ORIGIN_CON_ID",
];

/// Columns of `*_CONSTRAINTS`.
const CONSTRAINT_COL_LI: &[&str] = &[
  "OWNER",
  "CONSTRAINT_NAME",
  "CONSTRAINT_TYPE",
  "TABLE_NAME",
  "SEARCH_CONDITION",
  "SEARCH_CONDITION_VC",
  "R_OWNER",
  "R_CONSTRAINT_NAME",
  "DELETE_RULE",
  "STATUS",
  "DEFERRABLE",
  "DEFERRED",
  "VALIDATED",
  "GENERATED",
  "BAD",
  "RELY",
  "LAST_CHANGE",
  "INDEX_OWNER",
  "INDEX_NAME",
  "INVALID",
  "VIEW_RELATED",
  "ORIGIN_CON_ID",
];

/// Columns of `*_CONS_COLUMNS`.
const CONS_COLUMN_COL_LI: &[&str] = &[
  "OWNER",
  "CONSTRAINT_NAME",
  "TABLE_NAME",
  "COLUMN_NAME",
  "POSITION",
  "ORIGIN_CON_ID",
];

/// Columns of `*_INDEXES`.
const INDEX_COL_LI: &[&str] = &[
  "OWNER",
  "INDEX_NAME",
  "INDEX_TYPE",
  "TABLE_OWNER",
  "TABLE_NAME",
  "TABLE_TYPE",
  "UNIQUENESS",
  "COMPRESSION",
  "PREFIX_LENGTH",
  "TABLESPACE_NAME",
  "INI_TRANS",
  "MAX_TRANS",
  "INITIAL_EXTENT",
  "NEXT_EXTENT",
  "MIN_EXTENTS",
  "MAX_EXTENTS",
  "PCT_INCREASE",
  "PCT_THRESHOLD",
  "INCLUDE_COLUMN",
  "FREELISTS",
  "FREELIST_GROUPS",
  "PCT_FREE",
  "LOGGING",
  "BLEVEL",
  "LEAF_BLOCKS",
  "DISTINCT_KEYS",
  "AVG_LEAF_BLOCKS_PER_KEY",
  "AVG_DATA_BLOCKS_PER_KEY",
  "CLUSTERING_FACTOR",
  "STATUS",
  "NUM_ROWS",
  "SAMPLE_SIZE",
  "LAST_ANALYZED",
  "PARTITIONED",
  "TEMPORARY",
  "GENERATED",
  "SECONDARY",
  "BUFFER_POOL",
  "FLASH_CACHE",
  "CELL_FLASH_CACHE",
  "USER_STATS",
  "DURATION",
  "PCT_DIRECT_ACCESS",
  "ITYP_OWNER",
  "ITYP_NAME",
  "PARAMETERS",
  "GLOBAL_STATS",
  "DOMIDX_STATUS",
  "DOMIDX_OPSTATUS",
  "FUNCIDX_STATUS",
  "JOIN_INDEX",
  "IOT_REDUNDANT_PKEY_ELIM",
  "DROPPED",
  "VISIBILITY",
  "DOMIDX_MANAGEMENT",
  "SEGMENT_CREATED",
  "ORPHANED_ENTRIES",
  "INDEXING",
  "AUTO",
  "CONSTRAINT",
  "CON_OWNER",
  "CON_NAME",
];

/// Columns of `*_IND_COLUMNS`.
const IND_COLUMN_COL_LI: &[&str] = &[
  "INDEX_OWNER",
  "INDEX_NAME",
  "TABLE_OWNER",
  "TABLE_NAME",
  "COLUMN_NAME",
  "COLUMN_POSITION",
  "COLUMN_LENGTH",
  "CHAR_LENGTH",
  "DESCEND",
  "COLLATED_COLUMN_ID",
];

/// Synthesizes `*_TABLES`.
pub(crate) fn table_row_li<'a>(
  cat: &'a DictCatalog,
  family: ViewFamily,
  session: &DictSession,
) -> DictRowList<'a> {
  cat
    .table_li
    .iter()
    .filter(|table| cat.table_visible(table, family, session))
    .map(|table| {
      let owner = cat.owner_name(table.schema_id);
      DictRow::new()
        .null_li(TABLE_COL_LI)
        .text("OWNER", owner)
        .text("TABLE_NAME", table.name.as_str())
        .text("TABLESPACE_NAME", table.tablespace.as_str())
        .text("STATUS", "VALID")
        .text("LOGGING", "YES")
        .text(
          "DEGREE",
          if table.parallel_degree == 1 {
            "1"
          } else {
            "DEFAULT"
          },
        )
        .text("CACHE", "N")
        .text("TABLE_LOCK", "ENABLED")
        .text("PARTITIONED", "NO")
        .text("TEMPORARY", if table.temporary { "Y" } else { "N" })
        .text("SECONDARY", "N")
        .text("NESTED", "NO")
        .text("BUFFER_POOL", "DEFAULT")
        .text("FLASH_CACHE", "DEFAULT")
        .text("CELL_FLASH_CACHE", "DEFAULT")
        .text("ROW_MOVEMENT", "DISABLED")
        .text("GLOBAL_STATS", "NO")
        .text("USER_STATS", "NO")
        .text("SKIP_CORRUPT", "DISABLED")
        .text("MONITORING", "YES")
        .text(
          "COMPRESSION",
          if table.compress {
            "ENABLED"
          } else {
            "DISABLED"
          },
        )
        .text("DROPPED", "NO")
        .text("READ_ONLY", "NO")
        .text("SEGMENT_CREATED", "YES")
        .text("RESULT_CACHE", "DEFAULT")
        .text("HAS_IDENTITY", "NO")
        .text("CONTAINER_DATA", "NO")
        .text("INMEMORY", "DISABLED")
        .text("DUPLICATED", "N")
        .text("SHARDED", "N")
        .text("EXTERNAL", "NO")
        .text("HYBRID", "NO")
        .text("CONTAINERS_DEFAULT", "NO")
        .text("CONTAINER_MAP", "NO")
        .text("EXTENDABLE_COLUMN", "NO")
        .text("HAS_SENSITIVE_COLUMN", "NO")
        .text("ADMITTANCE", "NO")
    })
    .collect()
}

/// One `*_TAB_COLUMNS` row.
fn tab_column_row<'a>(owner: &'a str, table_name: &'a str, col: &'a DictColumn) -> DictRow<'a> {
  let default_length = col
    .default_text
    .as_deref()
    .map(|text| i64::try_from(text.len()).unwrap_or(i64::MAX));
  DictRow::new()
    .null_li(TAB_COLUMN_COL_LI)
    .text("OWNER", owner)
    .text("TABLE_NAME", table_name)
    .text("COLUMN_NAME", col.name.as_str())
    .text("DATA_TYPE", col.oracle_type_name())
    .int("DATA_LENGTH", col.data_length())
    .int_opt("DATA_PRECISION", col.precision().map(i64::from))
    .int_opt("DATA_SCALE", col.scale().map(i64::from))
    .text("NULLABLE", if col.not_null { "N" } else { "Y" })
    .int("COLUMN_ID", i64::from(col.col_id.get()))
    .int_opt("DEFAULT_LENGTH", default_length)
    .text_opt("DATA_DEFAULT", col.default_text.as_deref())
    .int("CHAR_LENGTH", col.char_length())
    .text_opt("CHAR_USED", (col.char_length() > 0).then_some("B"))
    .text("HIDDEN_COLUMN", "NO")
    .text("VIRTUAL_COLUMN", "NO")
    .owned(
      "QUALIFIED_COL_NAME",
      format!("{owner}.{table_name}.{}", col.name),
    )
    .text("INMEMORY", "DISABLED")
    .text("DEFAULT_ON_NULL", "NO")
    .text("IDENTITY_COLUMN", "NO")
    .int("ORIGIN_CON_ID", 0)
}

/// Synthesizes `*_TAB_COLUMNS` across tables and views.
pub(crate) fn tab_column_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    for col in table.column_li.iter().filter(|col| !col.dropped) {
      row_li.push(tab_column_row(owner, table.name.as_str(), col));
    }
  }
  for object in cat
    .object_li
    .iter()
    .filter(|object| object.kind == super::DictObjectKind::View)
    .filter(|object| cat.object_visible(object, family, session))
  {
    let owner = cat.owner_name(object.schema_id);
    for col in object.column_li.iter().filter(|col| !col.dropped) {
      row_li.push(tab_column_row(owner, object.name.as_str(), col));
    }
  }
  row_li
}

/// Synthesizes `*_TAB_COMMENTS` across tables and views.
pub(crate) fn tab_comment_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    row_li.push(
      DictRow::new()
        .null_li(TAB_COMMENT_COL_LI)
        .text("OWNER", owner)
        .text("TABLE_NAME", table.name.as_str())
        .text("TABLE_TYPE", "TABLE")
        .text_opt("COMMENTS", table.comment.as_deref())
        .int("ORIGIN_CON_ID", 0),
    );
  }
  for object in cat
    .object_li
    .iter()
    .filter(|object| object.kind == super::DictObjectKind::View)
    .filter(|object| cat.object_visible(object, family, session))
  {
    let owner = cat.owner_name(object.schema_id);
    row_li.push(
      DictRow::new()
        .null_li(TAB_COMMENT_COL_LI)
        .text("OWNER", owner)
        .text("TABLE_NAME", object.name.as_str())
        .text("TABLE_TYPE", "VIEW")
        .text_opt("COMMENTS", object.comment.as_deref())
        .int("ORIGIN_CON_ID", 0),
    );
  }
  row_li
}

/// One `*_COL_COMMENTS` row.
fn col_comment_row<'a>(owner: &'a str, table_name: &'a str, col: &'a DictColumn) -> DictRow<'a> {
  DictRow::new()
    .null_li(COL_COMMENT_COL_LI)
    .text("OWNER", owner)
    .text("TABLE_NAME", table_name)
    .text("COLUMN_NAME", col.name.as_str())
    .text_opt("COMMENTS", col.comment.as_deref())
    .int("ORIGIN_CON_ID", 0)
}

/// Synthesizes `*_COL_COMMENTS` across tables and views.
pub(crate) fn col_comment_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    for col in table.column_li.iter().filter(|col| !col.dropped) {
      row_li.push(col_comment_row(owner, table.name.as_str(), col));
    }
  }
  for object in cat
    .object_li
    .iter()
    .filter(|object| object.kind == super::DictObjectKind::View)
    .filter(|object| cat.object_visible(object, family, session))
  {
    let owner = cat.owner_name(object.schema_id);
    for col in object.column_li.iter().filter(|col| !col.dropped) {
      row_li.push(col_comment_row(owner, object.name.as_str(), col));
    }
  }
  row_li
}

/// Synthesizes `*_CONSTRAINTS`.
pub(crate) fn constraint_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    for constraint in &table.constraint_li {
      let keyed = matches!(
        constraint.kind,
        ConstraintKind::PrimaryKey | ConstraintKind::Unique
      );
      row_li.push(
        DictRow::new()
          .null_li(CONSTRAINT_COL_LI)
          .text("OWNER", owner)
          .text("CONSTRAINT_NAME", constraint.name.as_str())
          .text("CONSTRAINT_TYPE", constraint.oracle_type())
          .text("TABLE_NAME", table.name.as_str())
          .text_opt(
            "DELETE_RULE",
            (constraint.kind == ConstraintKind::ForeignKey).then_some("NO ACTION"),
          )
          .text("STATUS", "ENABLED")
          .text("DEFERRABLE", "NOT DEFERRABLE")
          .text("DEFERRED", "IMMEDIATE")
          .text("VALIDATED", "VALIDATED")
          .text("GENERATED", "NAME")
          .text_opt("INDEX_OWNER", keyed.then_some(owner))
          .text_opt("INDEX_NAME", keyed.then_some(constraint.name.as_str()))
          .int("ORIGIN_CON_ID", 0),
      );
    }
  }
  row_li
}

/// Synthesizes `*_CONS_COLUMNS`.
pub(crate) fn cons_column_row_li<'a>(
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
    push_cons_column_row(&mut row_li, cat, table);
  }
  row_li
}

/// Appends the constrained columns of one table.
fn push_cons_column_row<'a>(
  row_li: &mut DictRowList<'a>,
  cat: &'a DictCatalog,
  table: &'a DictTable,
) {
  let owner = cat.owner_name(table.schema_id);
  for constraint in &table.constraint_li {
    for (position, col_id) in constraint.col_id_li.iter().enumerate() {
      let Some(col) = table.column(*col_id) else {
        continue;
      };
      row_li.push(
        DictRow::new()
          .null_li(CONS_COLUMN_COL_LI)
          .text("OWNER", owner)
          .text("CONSTRAINT_NAME", constraint.name.as_str())
          .text("TABLE_NAME", table.name.as_str())
          .text("COLUMN_NAME", col.name.as_str())
          .int("POSITION", i64::try_from(position + 1).unwrap_or(i64::MAX))
          .int("ORIGIN_CON_ID", 0),
      );
    }
  }
}

/// Synthesizes `*_INDEXES`.
pub(crate) fn index_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    for index in &table.index_li {
      row_li.push(
        DictRow::new()
          .null_li(INDEX_COL_LI)
          .text("OWNER", owner)
          .text("INDEX_NAME", index.name.as_str())
          .text("INDEX_TYPE", "NORMAL")
          .text("TABLE_OWNER", owner)
          .text("TABLE_NAME", table.name.as_str())
          .text("TABLE_TYPE", "TABLE")
          .text(
            "UNIQUENESS",
            if index.unique { "UNIQUE" } else { "NONUNIQUE" },
          )
          .text(
            "COMPRESSION",
            if table.compress {
              "ENABLED"
            } else {
              "DISABLED"
            },
          )
          .text("TABLESPACE_NAME", table.tablespace.as_str())
          .text("LOGGING", "YES")
          .text("STATUS", "VALID")
          .text("PARTITIONED", "NO")
          .text("TEMPORARY", "N")
          .text("GENERATED", "N")
          .text("SECONDARY", "N")
          .text("BUFFER_POOL", "DEFAULT")
          .text("FLASH_CACHE", "DEFAULT")
          .text("CELL_FLASH_CACHE", "DEFAULT")
          .text("GLOBAL_STATS", "NO")
          .text("USER_STATS", "NO")
          .text("DROPPED", "NO")
          .text("VISIBILITY", "VISIBLE")
          .text("SEGMENT_CREATED", "YES")
          .text("ORPHANED_ENTRIES", "NO")
          .text("INDEXING", "YES")
          .text("AUTO", "N")
          .text_opt("CONSTRAINT", index.unique.then_some("UNIQUE"))
          .text_opt("CON_OWNER", index.unique.then_some(owner))
          .text_opt("CON_NAME", index.unique.then_some(index.name.as_str())),
      );
    }
  }
  row_li
}

/// Synthesizes `*_IND_COLUMNS`.
pub(crate) fn ind_column_row_li<'a>(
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
    let owner = cat.owner_name(table.schema_id);
    for index in &table.index_li {
      for (position, col_id) in index.col_id_li.iter().enumerate() {
        let Some(col) = table.column(*col_id) else {
          continue;
        };
        row_li.push(
          DictRow::new()
            .null_li(IND_COLUMN_COL_LI)
            .text("INDEX_OWNER", owner)
            .text("INDEX_NAME", index.name.as_str())
            .text("TABLE_OWNER", owner)
            .text("TABLE_NAME", table.name.as_str())
            .text("COLUMN_NAME", col.name.as_str())
            .int(
              "COLUMN_POSITION",
              i64::try_from(position + 1).unwrap_or(i64::MAX),
            )
            .int("COLUMN_LENGTH", col.data_length())
            .int("CHAR_LENGTH", col.char_length())
            .text("DESCEND", "ASC"),
        );
      }
    }
  }
  row_li
}
