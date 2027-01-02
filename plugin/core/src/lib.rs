//! PostgreSQL extension registry, installation state, scope deltas, and sync
//! plugin execution core.
//!
//! This crate owns the concrete runtime registry (`PluginRegistry`, `PluginSet`,
//! `DbPluginState`, `PluginDelta`) and installation/drop lifecycle built
//! strictly on top of `anydb_spi_plugin` and `anydb_spi_type`.

#![forbid(unsafe_code)]

mod array;
mod crypto;
mod datum;
mod def;
mod host;
mod jsonb;
mod name;
mod registry;
mod scope;
mod set;
mod sqlstate;
mod view;

pub use array::{SqlArray, SqlArrayBuilder, SqlArrayRef};
pub use crypto::{Md5, Sha1, ct_eq, hmac_md5, hmac_sha1, md5, random_fill, sha1, wipe_bytes};
pub use datum::{
  args, bytea, cmp_ord, err_sqlstate, f32, i32, i64, plugin_err, text, text_array, type_err, uuid,
};
pub use def::{
  PluginFuncDef, PluginFuncHandler, ScalarPluginFn, SetPluginFn, SetPluginFnPtr, ascii_lower,
  normalize_ext_name,
};
pub use host::{LocalPluginCallCtx, PluginAbort};
pub use jsonb::{
  MAX_JSONB_DEPTH, is_json_number, jsonb_build_object, jsonb_from_json_str, try_jsonb_from_vec,
  try_jsonb_to_string, write_datum_json,
};
pub use name::{ExtName, INLINE_CAP, NameFold};
pub use registry::{
  AvailableExtension, FuncSig, InstallExtOpt, InstalledExtension, PluginRegistry,
};
pub use scope::{
  BuiltinCatalog, BuiltinContribution, BuiltinEntry, DbPluginState, ErasedPlugin,
  InstalledSnapshot, PluginDelta, PluginUndoOp,
};
pub use set::PluginSet;

/// Maximum number of elements permitted in a pgvector `vector` value or type modifier.
pub const VECTOR_MAX_DIM: usize = 16_000;
pub use sqlstate::{
  SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE, SQLSTATE_DATA_EXCEPTION,
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DEPENDENT_OBJECTS_EXIST, SQLSTATE_DIVISION_BY_ZERO,
  SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
  SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, SQLSTATE_NULL_VALUE_NOT_ALLOWED,
  SQLSTATE_NUMERIC_OUT_OF_RANGE, SQLSTATE_OUT_OF_MEMORY, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_STATEMENT_TOO_COMPLEX, SQLSTATE_SYNTAX_ERROR,
  SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
};
