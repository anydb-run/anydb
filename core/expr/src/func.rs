//! Built-in scalar function registry.
//!
//! Every built-in gets a stable [`FuncId`]. The SQL name to id mapping is a
//! perfect hash table built at compile time, and each id carries a minimal
//! signature for binder overload checks.

use anydb_base::SqlType;
use strum::{EnumIter, IntoEnumIterator};

/// Minimal signature of a built-in function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FuncSig {
  /// Leading argument types; trailing arguments are optional or variadic.
  pub arg_li: &'static [SqlType],
  /// Result type.
  pub ret: SqlType,
  /// Whether extra trailing arguments are accepted.
  pub variadic: bool,
}

macro_rules! func_table {
  ($( $variant:ident => $name:literal, [$($arg:expr),*], $ret:expr, $variadic:literal; )*) => {
    /// Identity of a built-in scalar function.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, EnumIter)]
    pub enum FuncId {
      $(
        #[doc = $name]
        $variant,
      )*
    }

    impl FuncId {
      /// SQL name used by the parser and catalogs.
      pub const fn sql_name(self) -> &'static str {
        match self {
          $( Self::$variant => $name, )*
        }
      }

      /// Minimal signature used for overload resolution.
      pub const fn signature(self) -> FuncSig {
        match self {
          $(
            Self::$variant => FuncSig {
              arg_li: &[$($arg),*],
              ret: $ret,
              variadic: $variadic,
            },
          )*
        }
      }

      /// Resolves a SQL name to its built-in id.
      pub fn from_name(name: &str) -> Option<Self> {
        FUNC_BY_NAME.get(name).copied()
      }

      /// Iterates over every built-in in declaration order.
      pub fn list() -> impl Iterator<Item = Self> {
        Self::iter()
      }
    }

    /// SQL name to built-in id, resolved at compile time.
    pub static FUNC_BY_NAME: phf::Map<&'static str, FuncId> = phf::phf_map! {
      $( $name => FuncId::$variant, )*
    };
  };
}

func_table! {
  Lower => "lower", [SqlType::Text], SqlType::Text, false;
  Upper => "upper", [SqlType::Text], SqlType::Text, false;
  Casefold => "casefold", [SqlType::Text], SqlType::Text, false;
  Length => "length", [SqlType::Text], SqlType::Int4, false;
  CharLength => "char_length", [SqlType::Text], SqlType::Int4, false;
  CharacterLength => "character_length", [SqlType::Text], SqlType::Int4, false;
  OctetLength => "octet_length", [SqlType::Text], SqlType::Int4, false;
  BitLength => "bit_length", [SqlType::Text], SqlType::Int4, false;
  Substr => "substr", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  Substring => "substring", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  Position => "position", [SqlType::Text, SqlType::Text], SqlType::Int4, false;
  Strpos => "strpos", [SqlType::Text, SqlType::Text], SqlType::Int4, false;
  Replace => "replace", [SqlType::Text, SqlType::Text, SqlType::Text], SqlType::Text, false;
  SplitPart => "split_part", [SqlType::Text, SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Like => "like", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  LikeInsensitive => "ilike", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  Concat => "concat", [SqlType::Text], SqlType::Text, true;
  ConcatWs => "concat_ws", [SqlType::Text, SqlType::Text], SqlType::Text, true;
  Repeat => "repeat", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Reverse => "reverse", [SqlType::Text], SqlType::Text, false;
  Left => "left", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Right => "right", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Btrim => "btrim", [SqlType::Text], SqlType::Text, true;
  Trim => "trim", [SqlType::Text], SqlType::Text, false;
  Ltrim => "ltrim", [SqlType::Text], SqlType::Text, true;
  Rtrim => "rtrim", [SqlType::Text], SqlType::Text, true;
  Lpad => "lpad", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  Rpad => "rpad", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  StartsWith => "starts_with", [SqlType::Text, SqlType::Text], SqlType::Bool, false;
  Ascii => "ascii", [SqlType::Text], SqlType::Int4, false;
  Chr => "chr", [SqlType::Int4], SqlType::Text, false;
  Format => "format", [SqlType::Text], SqlType::Text, true;
  RegexpLike => "regexp_like", [SqlType::Text, SqlType::Text], SqlType::Bool, false;
  RegexpMatch => "regexp_match", [SqlType::Text, SqlType::Text], SqlType::Text, false;
  RegexpReplace => "regexp_replace", [SqlType::Text, SqlType::Text, SqlType::Text], SqlType::Text, false;
  RegexpSplitToArray => "regexp_split_to_array", [SqlType::Text, SqlType::Text], SqlType::Text, false;
  Now => "now", [], SqlType::TimestampTz, false;
  TransactionTimestamp => "transaction_timestamp", [], SqlType::TimestampTz, false;
  StatementTimestamp => "statement_timestamp", [], SqlType::TimestampTz, false;
  ClockTimestamp => "clock_timestamp", [], SqlType::TimestampTz, false;
  CurrentTimestamp => "current_timestamp", [], SqlType::TimestampTz, false;
  CurrentDate => "current_date", [], SqlType::Date, false;
  CurrentTime => "current_time", [], SqlType::Time, false;
  LocalTime => "localtime", [], SqlType::Time, false;
  LocalTimestamp => "localtimestamp", [], SqlType::Timestamp, false;
  DateTrunc => "date_trunc", [SqlType::Text, SqlType::TimestampTz], SqlType::TimestampTz, false;
  DatePart => "date_part", [SqlType::Text, SqlType::AnyElement], SqlType::Float8, false;
  Extract => "extract", [SqlType::Text, SqlType::AnyElement], SqlType::Float8, false;
  Age => "age", [SqlType::TimestampTz], SqlType::Text, true;
  Timezone => "timezone", [SqlType::Text, SqlType::TimestampTz], SqlType::Timestamp, false;
  TimestampToTz => "timestamp_to_tz", [SqlType::Text, SqlType::Timestamp], SqlType::TimestampTz, false;
  UuidV4 => "uuidv4", [], SqlType::Uuid, false;
  UuidV7 => "uuidv7", [], SqlType::Uuid, false;
  GenRandomUuid => "gen_random_uuid", [], SqlType::Uuid, false;
  JsonbGet => "jsonb_get", [SqlType::Jsonb, SqlType::Text], SqlType::Jsonb, false;
  JsonbGetText => "jsonb_get_text", [SqlType::Jsonb, SqlType::Text], SqlType::Text, false;
  JsonbPathGet => "jsonb_path_get", [SqlType::Jsonb, SqlType::Text], SqlType::Jsonb, false;
  JsonbPathGetText => "jsonb_path_get_text", [SqlType::Jsonb, SqlType::Text], SqlType::Text, false;
  JsonbConcat => "jsonb_concat", [SqlType::Jsonb, SqlType::Jsonb], SqlType::Jsonb, false;
  JsonbContains => "jsonb_contains", [SqlType::Jsonb, SqlType::Jsonb], SqlType::Bool, false;
  JsonbExists => "jsonb_exists", [SqlType::Jsonb, SqlType::Text], SqlType::Bool, false;
  JsonbTypeof => "jsonb_typeof", [SqlType::Jsonb], SqlType::Text, false;
  JsonbArrayLength => "jsonb_array_length", [SqlType::Jsonb], SqlType::Int4, false;
  JsonbBuildObject => "jsonb_build_object", [SqlType::AnyElement], SqlType::Jsonb, true;
  JsonbBuildArray => "jsonb_build_array", [SqlType::AnyElement], SqlType::Jsonb, true;
  JsonbSet => "jsonb_set", [SqlType::Jsonb, SqlType::AnyElement, SqlType::Jsonb], SqlType::Jsonb, true;
  JsonbInsert => "jsonb_insert", [SqlType::Jsonb, SqlType::AnyElement, SqlType::Jsonb], SqlType::Jsonb, true;
  JsonbStripNulls => "jsonb_strip_nulls", [SqlType::Jsonb], SqlType::Jsonb, false;
  ToJsonb => "to_jsonb", [SqlType::AnyElement], SqlType::Jsonb, false;
  ToJson => "to_json", [SqlType::AnyElement], SqlType::Jsonb, false;
  ArrayGet => "array_get", [SqlType::AnyArray, SqlType::Int4], SqlType::AnyElement, false;
  Unnest => "unnest", [SqlType::AnyArray], SqlType::AnyElement, false;
  NextVal => "nextval", [SqlType::Regclass], SqlType::Int8, false;
  MakeInterval => "make_interval", [
    SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int4,
    SqlType::Int4, SqlType::Float8
  ], SqlType::Interval, false;
  GetBit => "get_bit", [SqlType::Bit, SqlType::Int4], SqlType::Int4, false;
  ArraySlice => "array_slice", [SqlType::AnyArray, SqlType::Int4, SqlType::Int4], SqlType::AnyArray, false;
  StringToArray => "string_to_array", [SqlType::Text, SqlType::Text], SqlType::AnyArray, true;
  ArrayToString => "array_to_string", [SqlType::AnyArray, SqlType::Text], SqlType::Text, true;
  ArrayPositions => "array_positions", [SqlType::AnyArray, SqlType::AnyElement], SqlType::AnyArray, false;
  ArrayRemove => "array_remove", [SqlType::AnyArray, SqlType::AnyElement], SqlType::AnyArray, false;
  WidthBucket => "width_bucket", [SqlType::AnyElement, SqlType::AnyElement], SqlType::Int4, true;
  DateBin => "date_bin", [SqlType::AnyElement, SqlType::TimestampTz, SqlType::TimestampTz], SqlType::TimestampTz, false;
  DateBinTs => "date_bin_ts", [SqlType::AnyElement, SqlType::Timestamp, SqlType::Timestamp], SqlType::Timestamp, false;
  ArrayLength => "array_length", [SqlType::AnyArray, SqlType::Int4], SqlType::Int4, false;
  Cardinality => "cardinality", [SqlType::AnyArray], SqlType::Int4, false;
  ArrayContains => "array_contains", [SqlType::AnyArray, SqlType::AnyArray], SqlType::Bool, false;
  ArrayContained => "array_contained", [SqlType::AnyArray, SqlType::AnyArray], SqlType::Bool, false;
  ArrayOverlap => "array_overlap", [SqlType::AnyArray, SqlType::AnyArray], SqlType::Bool, false;
  ArrayConcat => "array_cat", [SqlType::AnyArray, SqlType::AnyArray], SqlType::AnyArray, false;
  ArrayAppend => "array_append", [SqlType::AnyArray, SqlType::AnyElement], SqlType::AnyArray, false;
  ArrayAnyEq => "array_any_eq", [SqlType::AnyElement, SqlType::AnyArray], SqlType::Bool, false;
  ArrayPosition => "array_position", [SqlType::AnyArray, SqlType::AnyElement], SqlType::Int4, true;
  ArrayMake => "array_make", [SqlType::AnyElement], SqlType::AnyArray, true;
  Abs => "abs", [SqlType::AnyElement], SqlType::AnyElement, false;
  Greatest => "greatest", [SqlType::AnyElement], SqlType::AnyElement, true;
  Least => "least", [SqlType::AnyElement], SqlType::AnyElement, true;
  Ceil => "ceil", [SqlType::Float8], SqlType::Float8, false;
  Ceiling => "ceiling", [SqlType::Float8], SqlType::Float8, false;
  Floor => "floor", [SqlType::Float8], SqlType::Float8, false;
  Round => "round", [SqlType::Float8], SqlType::Float8, false;
  Trunc => "trunc", [SqlType::Float8], SqlType::Float8, false;
  Sqrt => "sqrt", [SqlType::Float8], SqlType::Float8, false;
  Power => "power", [SqlType::Float8, SqlType::Float8], SqlType::Float8, false;
  Pow => "pow", [SqlType::Float8, SqlType::Float8], SqlType::Float8, false;
  Exp => "exp", [SqlType::Float8], SqlType::Float8, false;
  Ln => "ln", [SqlType::Float8], SqlType::Float8, false;
  Log => "log", [SqlType::Float8], SqlType::Float8, false;
  Log10 => "log10", [SqlType::Float8], SqlType::Float8, false;
  Sign => "sign", [SqlType::Float8], SqlType::Float8, false;
  Mod => "mod", [SqlType::AnyElement, SqlType::AnyElement], SqlType::AnyElement, false;
  VecL1Distance => "vec_l1_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecL2Distance => "vec_l2_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecCosineDistance => "vec_cosine_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecNegativeInnerProduct => "vec_negative_inner_product", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecL2Norm => "vec_l2_norm", [SqlType::Vector], SqlType::Float8, false;
  VecDims => "vec_dims", [SqlType::Vector], SqlType::Int4, false;
  TsvectorMatch => "tsvector_match", [SqlType::Text, SqlType::Text], SqlType::Bool, false;
  ToTsvector => "to_tsvector", [SqlType::Text], SqlType::Text, true;
  ToTsquery => "to_tsquery", [SqlType::Text], SqlType::Text, true;
  PlaintoTsquery => "plainto_tsquery", [SqlType::Text], SqlType::Text, true;
  PhrasetoTsquery => "phraseto_tsquery", [SqlType::Text], SqlType::Text, true;
  WebsearchToTsquery => "websearch_to_tsquery", [SqlType::Text], SqlType::Text, true;
  TsRank => "ts_rank", [SqlType::Text, SqlType::Text], SqlType::Float8, true;
  TsRankCd => "ts_rank_cd", [SqlType::Text, SqlType::Text], SqlType::Float8, true;
  Setweight => "setweight", [SqlType::Text, SqlType::Text], SqlType::Text, false;
  Strip => "strip", [SqlType::Text], SqlType::Text, false;
  TsvectorConcat => "tsvector_concat", [SqlType::Text, SqlType::Text], SqlType::Text, false;
  Crc32 => "crc32", [SqlType::Text], SqlType::Int4, false;
  Random => "random", [], SqlType::Float8, false;
  Version => "version", [], SqlType::Text, false;
  CurrentDatabase => "current_database", [], SqlType::Name, false;
  CurrentCatalog => "current_catalog", [], SqlType::Name, false;
  CurrentSchema => "current_schema", [], SqlType::Name, false;
  CurrentSchemas => "current_schemas", [SqlType::Bool], SqlType::Text, false;
  CurrentUser => "current_user", [], SqlType::Name, false;
  SessionUser => "session_user", [], SqlType::Name, false;
  CurrentRole => "current_role", [], SqlType::Name, false;
  CurrentTenant => "current_tenant", [], SqlType::Text, false;
  CurrentSetting => "current_setting", [SqlType::Text], SqlType::Text, true;
  SetConfig => "set_config", [SqlType::Text, SqlType::Text, SqlType::Bool], SqlType::Text, false;
  PgBackendPid => "pg_backend_pid", [], SqlType::Int4, false;
  PgIsInRecovery => "pg_is_in_recovery", [], SqlType::Bool, false;
  PgIsOtherTempSchema => "pg_is_other_temp_schema", [], SqlType::Bool, true;
  PgEncodingToChar => "pg_encoding_to_char", [SqlType::Int4], SqlType::Text, false;
  ToChar => "to_char", [SqlType::AnyElement, SqlType::Text], SqlType::Text, true;
  ToHex => "to_hex", [SqlType::Int8], SqlType::Text, false;
  Decode => "decode", [SqlType::Text, SqlType::Text], SqlType::Bytea, false;
  Encode => "encode", [SqlType::Bytea, SqlType::Text], SqlType::Text, false;
  ConvertTo => "convert_to", [SqlType::Text, SqlType::Text], SqlType::Bytea, false;
  ConvertFrom => "convert_from", [SqlType::Bytea, SqlType::Text], SqlType::Text, false;
  Sha224 => "sha224", [SqlType::Bytea], SqlType::Bytea, false;
  Sha256 => "sha256", [SqlType::Bytea], SqlType::Bytea, false;
  Sha384 => "sha384", [SqlType::Bytea], SqlType::Bytea, false;
  Sha512 => "sha512", [SqlType::Bytea], SqlType::Bytea, false;
  ToTimestamp => "to_timestamp", [SqlType::Float8], SqlType::TimestampTz, false;
  PgTablespaceLocation => "pg_tablespace_location", [SqlType::Oid], SqlType::Text, false;
  FormatType => "format_type", [SqlType::Oid, SqlType::Int4], SqlType::Text, false;
  PgTypeof => "pg_typeof", [SqlType::AnyElement], SqlType::Text, false;
  ToRegclass => "to_regclass", [SqlType::Text], SqlType::Regclass, false;
  PgGetExpr => "pg_get_expr", [SqlType::AnyElement, SqlType::Oid], SqlType::Text, true;
  PgGetIndexdef => "pg_get_indexdef", [SqlType::Oid], SqlType::Text, true;
  PgGetConstraintdef => "pg_get_constraintdef", [SqlType::Oid], SqlType::Text, true;
  PgGetTriggerdef => "pg_get_triggerdef", [SqlType::Oid], SqlType::Text, true;
  PgGetRuledef => "pg_get_ruledef", [SqlType::Oid], SqlType::Text, true;
  PgGetPartkeydef => "pg_get_partkeydef", [SqlType::Oid], SqlType::Text, false;
  PgGetPartbounddef => "pg_get_partbounddef", [SqlType::Oid], SqlType::Text, false;
  PgGetFunctiondef => "pg_get_functiondef", [SqlType::Oid], SqlType::Text, false;
  PgGetFunctionArguments => "pg_get_function_arguments", [SqlType::Oid], SqlType::Text, false;
  PgGetFunctionIdentityArguments => "pg_get_function_identity_arguments", [SqlType::Oid], SqlType::Text, false;
  PgGetFunctionResult => "pg_get_function_result", [SqlType::Oid], SqlType::Text, false;
  PgGetViewdef => "pg_get_viewdef", [SqlType::AnyElement], SqlType::Text, true;
  PgGetUserbyid => "pg_get_userbyid", [SqlType::Oid], SqlType::Name, false;
  QuoteIdent => "quote_ident", [SqlType::Text], SqlType::Text, false;
  QuoteLiteral => "quote_literal", [SqlType::Text], SqlType::Text, false;
  ObjDescription => "obj_description", [SqlType::Oid], SqlType::Text, true;
  ShobjDescription => "shobj_description", [SqlType::Oid, SqlType::Text], SqlType::Text, false;
  ColDescription => "col_description", [SqlType::Oid, SqlType::Int4], SqlType::Text, false;
  PgRelationSize => "pg_relation_size", [SqlType::Regclass], SqlType::Int8, true;
  PgTableSize => "pg_table_size", [SqlType::Regclass], SqlType::Int8, false;
  PgTotalRelationSize => "pg_total_relation_size", [SqlType::Regclass], SqlType::Int8, false;
  PgDatabaseSize => "pg_database_size", [SqlType::AnyElement], SqlType::Int8, false;
  PgTablespaceSize => "pg_tablespace_size", [SqlType::AnyElement], SqlType::Int8, false;
  PgSizePretty => "pg_size_pretty", [SqlType::Int8], SqlType::Text, false;
  HasTablePrivilege => "has_table_privilege", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  HasDatabasePrivilege => "has_database_privilege", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  HasSchemaPrivilege => "has_schema_privilege", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  HasFunctionPrivilege => "has_function_privilege", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  HasSequencePrivilege => "has_sequence_privilege", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  PgHasRole => "pg_has_role", [SqlType::AnyElement, SqlType::Text], SqlType::Bool, true;
  PgRelationIsPublishable => "pg_relation_is_publishable", [SqlType::Oid], SqlType::Bool, false;
  PgAdvisoryLock => "pg_advisory_lock", [SqlType::Int8], SqlType::Void, true;
  PgTryAdvisoryLock => "pg_try_advisory_lock", [SqlType::Int8], SqlType::Bool, true;
  PgAdvisoryUnlock => "pg_advisory_unlock", [SqlType::Int8], SqlType::Bool, true;
  PgAdvisoryUnlockAll => "pg_advisory_unlock_all", [], SqlType::Bool, false;
  PgAdvisoryXactLock => "pg_advisory_xact_lock", [SqlType::Int8], SqlType::Void, true;
  PgTryAdvisoryXactLock => "pg_try_advisory_xact_lock", [SqlType::Int8], SqlType::Bool, true;
  PgSleep => "pg_sleep", [SqlType::Float8], SqlType::Void, false;
  PgNotify => "pg_notify", [SqlType::Text, SqlType::Text], SqlType::Void, false;
  ExtFunc => "__ext_func", [], SqlType::AnyElement, true;
}

impl FuncId {
  /// Whether evaluation requires the PostgreSQL session and virtual catalog context.
  pub const fn is_sys_func(self) -> bool {
    matches!(
      self,
      Self::Version
        | Self::CurrentDatabase
        | Self::CurrentCatalog
        | Self::CurrentSchema
        | Self::CurrentSchemas
        | Self::CurrentUser
        | Self::SessionUser
        | Self::CurrentRole
        | Self::CurrentTenant
        | Self::CurrentSetting
        | Self::SetConfig
        | Self::PgBackendPid
        | Self::PgIsInRecovery
        | Self::PgIsOtherTempSchema
        | Self::PgEncodingToChar
        | Self::PgTablespaceLocation
        | Self::FormatType
        | Self::PgTypeof
        | Self::NextVal
        | Self::ToRegclass
        | Self::PgGetExpr
        | Self::PgGetIndexdef
        | Self::PgGetConstraintdef
        | Self::PgGetTriggerdef
        | Self::PgGetRuledef
        | Self::PgGetPartkeydef
        | Self::PgGetPartbounddef
        | Self::PgGetFunctiondef
        | Self::PgGetFunctionArguments
        | Self::PgGetFunctionIdentityArguments
        | Self::PgGetFunctionResult
        | Self::PgGetViewdef
        | Self::PgGetUserbyid
        | Self::QuoteIdent
        | Self::QuoteLiteral
        | Self::ObjDescription
        | Self::ShobjDescription
        | Self::ColDescription
        | Self::PgRelationSize
        | Self::PgTableSize
        | Self::PgTotalRelationSize
        | Self::PgDatabaseSize
        | Self::PgTablespaceSize
        | Self::PgSizePretty
        | Self::HasTablePrivilege
        | Self::HasDatabasePrivilege
        | Self::HasSchemaPrivilege
        | Self::HasFunctionPrivilege
        | Self::HasSequencePrivilege
        | Self::PgHasRole
        | Self::PgRelationIsPublishable
        | Self::PgAdvisoryLock
        | Self::PgTryAdvisoryLock
        | Self::PgAdvisoryUnlock
        | Self::PgAdvisoryUnlockAll
        | Self::PgAdvisoryXactLock
        | Self::PgTryAdvisoryXactLock
        | Self::ExtFunc
    )
  }
}
