//! Built-in PostgreSQL replication publication SRF metadata (`GV6_74`).
//!
//! Queries against `pg_get_publication_tables` and
//! `pg_get_publication_sequences` go through standard SQL planning and
//! execution via [`PgSysViewProvider::eval_pub_srf`] instead of string matching.

use anydb_plugin_core::PluginFuncDef;
use anydb_spi_plugin::{
  PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginOutCol, PluginResult, PluginSetBuf,
};
use anydb_spi_type::{Datum, SqlType};

const PUB_TABLE_OUT_COL_LI: &[PluginOutCol] = &[
  PluginOutCol::static_def("pubid", SqlType::Oid),
  PluginOutCol::static_def("relid", SqlType::Oid),
  PluginOutCol::static_def("attrs", SqlType::Int2Vector),
  PluginOutCol::static_def("qual", SqlType::PgNodeTree),
];

const PUB_SEQ_OUT_COL_LI: &[PluginOutCol] = &[PluginOutCol::static_def("relid", SqlType::Oid)];

const fn noop_pub_srf(
  _arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
  _out: &mut PluginSetBuf,
) -> PluginResult<()> {
  Ok(())
}

/// Positional argument names for built-in publication catalog SRFs.
pub(crate) fn pub_srf_arg_name_li(name: &str, arg_cnt: usize) -> Option<Vec<String>> {
  match name {
    "pg_get_publication_sequences" if arg_cnt >= 1 => Some(vec![String::from("pubnames")]),
    "pg_get_publication_tables" if arg_cnt == 1 => Some(vec![String::from("pubnames")]),
    "pg_get_publication_tables" if arg_cnt == 2 => {
      Some(vec![String::from("pubnames"), String::from("relid")])
    }
    _ => None,
  }
}

/// Binder signature for built-in publication catalog SRFs.
pub(crate) fn pub_srf_spi_def(name: &str, arg_ty_li: &[SqlType]) -> Option<SpiPluginFuncDef> {
  match name {
    "pg_get_publication_sequences" => {
      let [first, ..] = arg_ty_li else {
        return None;
      };
      if matches!(
        first,
        SqlType::Text | SqlType::Varchar | SqlType::Name | SqlType::Unknown
      ) && arg_ty_li.iter().all(|t| {
        matches!(
          t,
          SqlType::Text | SqlType::Varchar | SqlType::Name | SqlType::Unknown
        )
      }) {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_sequences",
            &[SqlType::Text],
            SqlType::Record,
            PUB_SEQ_OUT_COL_LI,
          )
          .with_variadic(arg_ty_li.len() > 1)
          .with_strict(false),
        )
      } else if matches!(
        first,
        SqlType::TextArray | SqlType::VarcharArray | SqlType::NameArray
      ) && arg_ty_li.len() == 1
      {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_sequences",
            &[SqlType::TextArray],
            SqlType::Record,
            PUB_SEQ_OUT_COL_LI,
          )
          .with_strict(false),
        )
      } else {
        None
      }
    }
    "pg_get_publication_tables" => match arg_ty_li {
      [first]
        if matches!(
          first,
          SqlType::Text | SqlType::Varchar | SqlType::Name | SqlType::Unknown
        ) =>
      {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_tables",
            &[SqlType::Text],
            SqlType::Record,
            PUB_TABLE_OUT_COL_LI,
          )
          .with_strict(false),
        )
      }
      [first]
        if matches!(
          first,
          SqlType::TextArray | SqlType::VarcharArray | SqlType::NameArray
        ) =>
      {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_tables",
            &[SqlType::TextArray],
            SqlType::Record,
            PUB_TABLE_OUT_COL_LI,
          )
          .with_strict(false),
        )
      }
      [first, second]
        if matches!(
          first,
          SqlType::TextArray | SqlType::VarcharArray | SqlType::NameArray | SqlType::Unknown
        ) && matches!(
          second,
          SqlType::Oid
            | SqlType::Regclass
            | SqlType::Int2
            | SqlType::Int4
            | SqlType::Int8
            | SqlType::Unknown
        ) =>
      {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_tables",
            &[SqlType::TextArray, SqlType::Oid],
            SqlType::Record,
            PUB_TABLE_OUT_COL_LI,
          )
          .with_strict(false),
        )
      }
      _ if arg_ty_li.len() >= 2
        && arg_ty_li.iter().all(|t| {
          matches!(
            t,
            SqlType::Text | SqlType::Varchar | SqlType::Name | SqlType::Unknown
          )
        }) =>
      {
        Some(
          SpiPluginFuncDef::static_set(
            "pg_get_publication_tables",
            &[SqlType::Text],
            SqlType::Record,
            PUB_TABLE_OUT_COL_LI,
          )
          .with_variadic(true)
          .with_strict(false),
        )
      }
      _ => None,
    },
    _ => None,
  }
}

/// Core registry entries so execution resolves built-in publication SRF output schemas.
pub(crate) fn pub_srf_plugin_def_li() -> [PluginFuncDef; 3] {
  [
    PluginFuncDef::static_set_cols(
      "pg_get_publication_tables",
      &[SqlType::TextArray],
      SqlType::Record,
      PUB_TABLE_OUT_COL_LI,
      noop_pub_srf,
    )
    .with_strict(false),
    PluginFuncDef::static_set_cols(
      "pg_get_publication_tables",
      &[SqlType::TextArray, SqlType::Oid],
      SqlType::Record,
      PUB_TABLE_OUT_COL_LI,
      noop_pub_srf,
    )
    .with_strict(false),
    PluginFuncDef::static_set_cols(
      "pg_get_publication_sequences",
      &[SqlType::TextArray],
      SqlType::Record,
      PUB_SEQ_OUT_COL_LI,
      noop_pub_srf,
    )
    .with_variadic(true)
    .with_strict(false),
  ]
}
