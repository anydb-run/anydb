//! Built-in scalar function registry.
//!
//! Every built-in gets a stable [`FuncId`]. The SQL name to id mapping is a
//! perfect hash table built at compile time, and each id carries a minimal
//! signature for binder overload checks.

use anydb_base::{WireReader, WireWriter};
use anydb_spi_type::SqlType;

use crate::{
  error::{Error, Result},
  ir::{BinaryOp, ExprNode},
};

/// Stable identity of one user-defined routine.
///
/// The value is the catalog routine id, kept distinct from [`FuncId`] so a
/// dropped function cannot silently bind to a different signature. `0` is
/// reserved for "unbound" and rejected by [`Self::new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct RoutineId(u32);

impl RoutineId {
  /// Wraps a non-zero routine id.
  #[inline]
  pub const fn new(raw: u32) -> Option<Self> {
    if raw == 0 { None } else { Some(Self(raw)) }
  }

  /// Returns the raw catalog routine id.
  #[inline]
  pub const fn get(self) -> u32 {
    self.0
  }
}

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
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, strum::Display)]
    pub enum FuncId {
      $(
        #[doc = $name]
        #[strum(to_string = $name)]
        $variant,
      )*
      /// One user-defined routine resolved through the catalog.
      #[strum(to_string = "__sql_udf")]
      SqlUdf(RoutineId),
    }

    impl FuncId {
      /// Iterates every built-in variant; user routines are resolved by id.
      pub fn iter() -> impl Iterator<Item = Self> {
        BUILTIN_ID_LI.iter().copied()
      }

      /// SQL name used by the parser and catalogs.
      pub const fn sql_name(self) -> &'static str {
        match self {
          $( Self::$variant => $name, )*
          Self::SqlUdf(_) => SQL_UDF_TAG,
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
          // A user routine is variadic with an unknown result type; the
          // catalog supplies the exact signature before evaluation.
          Self::SqlUdf(_) => FuncSig {
            arg_li: &[SqlType::Any],
            ret: SqlType::Any,
            variadic: true,
          },
        }
      }

      /// Resolves a SQL name to its built-in id.
      pub fn from_name(name: &str) -> Option<Self> {
        FUNC_BY_NAME.get(name).copied()
      }

      /// Encodes this identity into a stable wire form.
      ///
      /// A built-in uses its persisted name, so adding a variant never changes
      /// the bytes of an existing function; a user routine uses its catalog id.
      pub fn encode(self, wire: &mut WireWriter) -> Result<()> {
        match self {
          Self::SqlUdf(id) => {
            wire.u8(1);
            wire.u32(id.get());
            Ok(())
          }
          _ => {
            wire.u8(0);
            wire.text(self.sql_name())?;
            Ok(())
          }
        }
      }

      /// Decodes one identity written by [`Self::encode`].
      pub fn decode(wire: &mut WireReader<'_>) -> Result<Self> {
        match wire.u8()? {
          0 => {
            let name = wire.str_ref()?;
            Self::from_name(name).ok_or(Error::InvalidArgument("unknown scalar function name"))
          }
          1 => {
            let raw = wire.u32()?;
            RoutineId::new(raw)
              .map(Self::SqlUdf)
              .ok_or(Error::InvalidArgument("routine id must be non-zero"))
          }
          _ => Err(Error::InvalidArgument("function identity tag")),
        }
      }
    }

    /// SQL name to built-in id, resolved at compile time.
    static FUNC_BY_NAME: phf::Map<&'static str, FuncId> = phf::phf_map! {
      $( $name => FuncId::$variant, )*
    };

    /// Every built-in id in declaration order.
    static BUILTIN_ID_LI: &[FuncId] = &[ $( FuncId::$variant, )* ];
  };
}

/// Persisted tag of a [`FuncId::SqlUdf`].
pub const SQL_UDF_TAG: &str = "__sql_udf";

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
  PgSubstringRegex => "__pg_substring_regex", [SqlType::Text, SqlType::Text], SqlType::Text, false;
  Position => "position", [SqlType::Text, SqlType::Text], SqlType::Int4, false;
  Strpos => "strpos", [SqlType::Text, SqlType::Text], SqlType::Int4, false;
  Replace => "replace", [SqlType::Text, SqlType::Text, SqlType::Text], SqlType::Text, false;
  SplitPart => "split_part", [SqlType::Text, SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Like => "like", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  LikeInsensitive => "ilike", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  // PostgreSQL declares `concat(VARIADIC "any")`: every argument is rendered
  // with its output text form, so integers, numerics and intervals concatenate
  // without an explicit cast.
  Concat => "concat", [SqlType::Any], SqlType::Text, true;
  ConcatWs => "concat_ws", [SqlType::Text, SqlType::Any], SqlType::Text, true;
  Repeat => "repeat", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Reverse => "reverse", [SqlType::Text], SqlType::Text, false;
  Left => "left", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Right => "right", [SqlType::Text, SqlType::Int4], SqlType::Text, false;
  Btrim => "btrim", [SqlType::Text], SqlType::Text, true;
  Trim => "trim", [SqlType::Text], SqlType::Text, true;
  Ltrim => "ltrim", [SqlType::Text], SqlType::Text, true;
  Rtrim => "rtrim", [SqlType::Text], SqlType::Text, true;
  Lpad => "lpad", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  Rpad => "rpad", [SqlType::Text, SqlType::Int4], SqlType::Text, true;
  StartsWith => "starts_with", [SqlType::Text, SqlType::Text], SqlType::Bool, false;
  Ascii => "ascii", [SqlType::Text], SqlType::Int4, false;
  Chr => "chr", [SqlType::Int4], SqlType::Text, false;
  Format => "format", [SqlType::Text], SqlType::Text, true;
  RegexpLike => "regexp_like", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  RegexpMatch => "regexp_match", [SqlType::Text, SqlType::Text], SqlType::TextArray, true;
  RegexpReplace => "regexp_replace", [SqlType::Text, SqlType::Text, SqlType::Text], SqlType::Text, true;
  RegexpSplitToArray => "regexp_split_to_array", [SqlType::Text, SqlType::Text], SqlType::TextArray, true;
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
  // MySQL's `date_add(base, interval)` has the same calendar shift as
  // `base + interval` but spells the operation as a two-argument call.
  DateAdd => "date_add", [SqlType::Timestamp, SqlType::Interval], SqlType::Timestamp, false;
  DateSub => "date_sub", [SqlType::Timestamp, SqlType::Interval], SqlType::Timestamp, false;
  // Internal variants selected by the binder from the argument types; they are
  // not reachable by name so the session-time-zone and wall-clock semantics
  // stay distinct at runtime.
  DateTruncTs => "__date_trunc_ts", [SqlType::Text, SqlType::Timestamp], SqlType::Timestamp, false;
  DateTruncTz => "__date_trunc_tz", [SqlType::Text, SqlType::TimestampTz, SqlType::Text], SqlType::TimestampTz, false;
  DateTruncInterval => "__date_trunc_interval", [SqlType::Text, SqlType::Interval], SqlType::Interval, false;
  DatePart => "date_part", [SqlType::Text, SqlType::AnyElement], SqlType::Float8, false;
  DatePartTs => "__date_part_ts", [SqlType::Text, SqlType::AnyElement], SqlType::Float8, false;
  Extract => "extract", [SqlType::Text, SqlType::AnyElement], SqlType::Numeric, false;
  ExtractTs => "__extract_ts", [SqlType::Text, SqlType::AnyElement], SqlType::Numeric, false;
  Age => "age", [SqlType::TimestampTz], SqlType::Interval, true;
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
  JsonBuildObject => "json_build_object", [SqlType::AnyElement], SqlType::Json, true;
  JsonbDelete => "jsonb_delete", [SqlType::Jsonb, SqlType::Text], SqlType::Jsonb, false;
  JsonbDeleteKeys => "jsonb_delete_keys", [SqlType::Jsonb, SqlType::TextArray], SqlType::Jsonb, false;
  JsonbDeleteIndex => "jsonb_delete_idx", [SqlType::Jsonb, SqlType::Int4], SqlType::Jsonb, false;
  JsonbDeletePath => "jsonb_delete_path", [SqlType::Jsonb, SqlType::TextArray], SqlType::Jsonb, false;
  JsonbExistsAny => "jsonb_exists_any", [SqlType::Jsonb, SqlType::TextArray], SqlType::Bool, false;
  JsonbExistsAll => "jsonb_exists_all", [SqlType::Jsonb, SqlType::TextArray], SqlType::Bool, false;
  JsonbBuildArray => "jsonb_build_array", [SqlType::AnyElement], SqlType::Jsonb, true;
  JsonBuildArray => "json_build_array", [SqlType::AnyElement], SqlType::Json, true;
  JsonbArrayElements => "jsonb_array_elements", [SqlType::Jsonb], SqlType::JsonbArray, false;
  JsonbArrayElementsText => "jsonb_array_elements_text", [SqlType::Jsonb], SqlType::TextArray, false;
  JsonArrayElements => "json_array_elements", [SqlType::Json], SqlType::JsonArray, false;
  JsonArrayElementsText => "json_array_elements_text", [SqlType::Json], SqlType::TextArray, false;
  JsonObjectKeys => "json_object_keys", [SqlType::Json], SqlType::TextArray, false;
  JsonbObjectKeys => "jsonb_object_keys", [SqlType::Jsonb], SqlType::TextArray, false;
  ArrayToJson => "array_to_json", [SqlType::AnyArray], SqlType::Json, false;
  JsonbSet => "jsonb_set", [SqlType::Jsonb, SqlType::AnyElement, SqlType::Jsonb], SqlType::Jsonb, true;
  JsonbInsert => "jsonb_insert", [SqlType::Jsonb, SqlType::AnyElement, SqlType::Jsonb], SqlType::Jsonb, true;
  JsonbStripNulls => "jsonb_strip_nulls", [SqlType::Jsonb, SqlType::Bool], SqlType::Jsonb, true;
  JsonStripNulls => "json_strip_nulls", [SqlType::Json, SqlType::Bool], SqlType::Json, true;
  ToJsonb => "to_jsonb", [SqlType::AnyElement], SqlType::Jsonb, false;
  ToJson => "to_json", [SqlType::AnyElement], SqlType::Json, false;
  ArrayGet => "array_get", [SqlType::AnyArray, SqlType::Int4], SqlType::AnyElement, false;
  Int2VectorGet => "__int2vector_get", [SqlType::Int2Vector, SqlType::Int4], SqlType::Int2, false;
  OidVectorGet => "__oidvector_get", [SqlType::OidVector, SqlType::Int4], SqlType::Oid, false;
  Unnest => "unnest", [SqlType::AnyArray], SqlType::AnyElement, false;
  GenerateSeries => "generate_series", [SqlType::Int4, SqlType::Int4, SqlType::Int4], SqlType::Int4Array, true;
  GenerateSubscripts => "generate_subscripts", [SqlType::AnyArray, SqlType::Int4], SqlType::Int4Array, false;
  MakeInterval => "make_interval", [
    SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int4, SqlType::Int4,
    SqlType::Int4, SqlType::Float8
  ], SqlType::Interval, false;
  GetBit => "get_bit", [SqlType::Bit, SqlType::Int4], SqlType::Int4, false;
  BitToInt8 => "__bit_to_int8", [SqlType::Bit], SqlType::Int8, false;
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
  ByteaConcat => "byteacat", [SqlType::Bytea, SqlType::Bytea], SqlType::Bytea, false;
  ArrayAppend => "array_append", [SqlType::AnyArray, SqlType::AnyElement], SqlType::AnyArray, false;
  ArrayAnyEq => "array_any_eq", [SqlType::AnyElement, SqlType::AnyArray], SqlType::Bool, false;
  ArrayAnyOp => "array_any_op", [SqlType::AnyElement, SqlType::AnyArray, SqlType::Int4], SqlType::Bool, false;
  ArrayAllOp => "array_all_op", [SqlType::AnyElement, SqlType::AnyArray, SqlType::Int4], SqlType::Bool, false;
  ArrayPosition => "array_position", [SqlType::AnyArray, SqlType::AnyElement], SqlType::Int4, true;
  ArrayMake => "array_make", [SqlType::AnyElement], SqlType::AnyArray, true;
  Abs => "abs", [SqlType::AnyElement], SqlType::AnyElement, false;
  Greatest => "greatest", [SqlType::AnyElement], SqlType::AnyElement, true;
  Least => "least", [SqlType::AnyElement], SqlType::AnyElement, true;
  Ceil => "ceil", [SqlType::Float8], SqlType::Float8, false;
  Ceiling => "ceiling", [SqlType::Float8], SqlType::Float8, false;
  Floor => "floor", [SqlType::Float8], SqlType::Float8, false;
  Round => "round", [SqlType::Float8], SqlType::Float8, true;
  Trunc => "trunc", [SqlType::Float8], SqlType::Float8, true;
  Sqrt => "sqrt", [SqlType::Float8], SqlType::Float8, false;
  Power => "power", [SqlType::Float8, SqlType::Float8], SqlType::Float8, false;
  NumericPower => "__numeric_power", [SqlType::Numeric, SqlType::Numeric], SqlType::Numeric, false;
  Pow => "pow", [SqlType::Float8, SqlType::Float8], SqlType::Float8, false;
  Exp => "exp", [SqlType::Float8], SqlType::Float8, false;
  Ln => "ln", [SqlType::Float8], SqlType::Float8, false;
  Log => "log", [SqlType::Float8], SqlType::Float8, true;
  Log10 => "log10", [SqlType::Float8], SqlType::Float8, false;
  Sign => "sign", [SqlType::Float8], SqlType::Float8, false;
  Mod => "mod", [SqlType::AnyElement, SqlType::AnyElement], SqlType::AnyElement, false;
  VecL1Distance => "vec_l1_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecL2Distance => "vec_l2_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecCosineDistance => "vec_cosine_distance", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecNegativeInnerProduct => "vec_negative_inner_product", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecL2Norm => "vec_l2_norm", [SqlType::Vector], SqlType::Float8, false;
  VecDims => "vec_dims", [SqlType::Vector], SqlType::Int4, false;
  VecDistanceCosine => "vec_distance_cosine", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecDistanceEuclidean => "vec_distance_euclidean", [SqlType::Vector, SqlType::Vector], SqlType::Float8, false;
  VecFromText => "vec_from_text", [SqlType::Text], SqlType::Vector, false;
  VecToText => "vec_to_text", [SqlType::Vector], SqlType::Text, false;
  JsonValid => "json_valid", [SqlType::Text], SqlType::Bool, false;
  JsonType => "json_type", [SqlType::Text], SqlType::Text, false;
  JsonUnquote => "json_unquote", [SqlType::Text], SqlType::Text, false;
  MatchAgainst => "match_against", [SqlType::Text], SqlType::Float8, true;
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
  ToChar => "to_char", [SqlType::AnyElement, SqlType::Text], SqlType::Text, true;
  DateFormat => "date_format", [SqlType::AnyElement, SqlType::Text], SqlType::Text, false;
  ToHex => "to_hex", [SqlType::Int8], SqlType::Text, false;
  Decode => "decode", [SqlType::Text, SqlType::Text], SqlType::Bytea, false;
  Encode => "encode", [SqlType::Bytea, SqlType::Text], SqlType::Text, false;
  ConvertTo => "convert_to", [SqlType::Text, SqlType::Text], SqlType::Bytea, false;
  ConvertFrom => "convert_from", [SqlType::Bytea, SqlType::Text], SqlType::Text, false;
  Md5 => "md5", [SqlType::Text], SqlType::Text, false;
  Sha224 => "sha224", [SqlType::Bytea], SqlType::Bytea, false;
  Sha256 => "sha256", [SqlType::Bytea], SqlType::Bytea, false;
  Sha384 => "sha384", [SqlType::Bytea], SqlType::Bytea, false;
  Sha512 => "sha512", [SqlType::Bytea], SqlType::Bytea, false;
  ToTimestamp => "to_timestamp", [SqlType::Float8], SqlType::TimestampTz, false;
  Nvl => "oracle_nvl", [SqlType::AnyElement, SqlType::AnyElement], SqlType::AnyElement, false;
  Nvl2 => "oracle_nvl2", [SqlType::AnyElement, SqlType::AnyElement, SqlType::AnyElement], SqlType::AnyElement, false;
  Coalesce => "coalesce", [SqlType::AnyElement], SqlType::AnyElement, true;
  OracleDecode => "oracle_decode", [SqlType::AnyElement, SqlType::AnyElement], SqlType::AnyElement, true;
  OracleToChar => "oracle_to_char", [SqlType::AnyElement, SqlType::Text], SqlType::Text, true;
  OracleToDate => "oracle_to_date", [SqlType::Text, SqlType::Text], SqlType::Date, false;
  OracleToTimestamp => "oracle_to_timestamp", [SqlType::Text, SqlType::Text], SqlType::Timestamp, false;
  OracleToNumber => "oracle_to_number", [SqlType::Text, SqlType::Text], SqlType::Numeric, false;
  Sysdate => "oracle_sysdate", [], SqlType::Date, false;
  Systimestamp => "oracle_systimestamp", [], SqlType::TimestampTz, false;
  AddMonths => "oracle_add_months", [SqlType::Timestamp, SqlType::Int4], SqlType::Timestamp, false;
  MonthsBetween => "oracle_months_between", [SqlType::Timestamp, SqlType::Timestamp], SqlType::Float8, false;
  OracleTrunc => "oracle_trunc", [SqlType::AnyElement], SqlType::AnyElement, true;
  Instr => "oracle_instr", [SqlType::Text, SqlType::Text], SqlType::Int4, true;
  OracleSubstr => "oracle_substr", [SqlType::Text, SqlType::Int8], SqlType::Text, true;
  OracleRegexpLike => "oracle_regexp_like", [SqlType::Text, SqlType::Text], SqlType::Bool, true;
  RegexpSubstr => "regexp_substr", [SqlType::Text, SqlType::Text], SqlType::Text, true;
  OracleRegexpReplace => "oracle_regexp_replace", [SqlType::Text, SqlType::Text, SqlType::Text], SqlType::Text, true;
  User => "oracle_user", [], SqlType::Text, false;
  Uid => "oracle_uid", [], SqlType::Int4, false;
  SysContext => "oracle_sys_context", [SqlType::Text, SqlType::Text], SqlType::Text, true;
  Contains => "oracle_contains", [SqlType::Text, SqlType::Text], SqlType::Int4, true;
  Sleep => "sleep", [SqlType::Float8], SqlType::Void, false;
  Notify => "notify", [SqlType::Text, SqlType::Text], SqlType::Void, false;
  // Lexicographic row comparison. Arguments are `(left_0, right_0, ...)`
  // pairs; the kernel evaluates one pair at a time and stops at the first
  // difference, so a volatile operand runs at most once.
  RowLt => "__row_lt", [SqlType::AnyElement, SqlType::AnyElement], SqlType::Bool, true;
  RowLe => "__row_le", [SqlType::AnyElement, SqlType::AnyElement], SqlType::Bool, true;
  RowGt => "__row_gt", [SqlType::AnyElement, SqlType::AnyElement], SqlType::Bool, true;
  RowGe => "__row_ge", [SqlType::AnyElement, SqlType::AnyElement], SqlType::Bool, true;
  ExtFunc => "__ext_func", [], SqlType::AnyElement, true;
  // Append overloads so existing catalog positions and wire names remain stable.
  JsonbGetIndex => "__jsonb_get_index", [SqlType::Jsonb, SqlType::Int4], SqlType::Jsonb, false;
  JsonbGetIndexText => "__jsonb_get_index_text", [SqlType::Jsonb, SqlType::Int4], SqlType::Text, false;
}

/// Purity and error-freedom class of a scalar function.
///
/// The optimizer queries this single capability table instead of maintaining
/// ad-hoc function whitelists across rewrite passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuncPurity {
  /// Deterministic, side-effect-free, and non-throwing for well-typed inputs.
  PureTotal,
  /// Deterministic and side-effect-free, but may raise on some input values.
  PureFallible,
  /// Depends on session or transaction state (clock, time zone, user context).
  Stable,
  /// May mutate state or return a different value on every call.
  Volatile,
  /// Requires engine session/catalog context or an opaque user routine body.
  System,
}

impl FuncId {
  /// Whether evaluation requires the engine session and virtual catalog context.
  pub const fn is_sys_func(self) -> bool {
    matches!(self, Self::ExtFunc)
  }

  /// Purity and error-freedom class of this function.
  pub const fn purity(self) -> FuncPurity {
    if self.is_sys_func() || matches!(self, Self::SqlUdf(_)) {
      return FuncPurity::System;
    }
    if self.is_volatile() {
      return FuncPurity::Volatile;
    }
    match self {
      Self::Now
      | Self::TransactionTimestamp
      | Self::StatementTimestamp
      | Self::CurrentTimestamp
      | Self::CurrentDate
      | Self::CurrentTime
      | Self::LocalTime
      | Self::LocalTimestamp
      | Self::DateTrunc
      | Self::DateTruncTz
      | Self::DatePart
      | Self::Extract
      | Self::Age
      | Self::DateBin
      | Self::ToChar
      | Self::DateFormat
      | Self::ToTimestamp
      | Self::OracleToChar
      | Self::OracleToDate
      | Self::OracleToTimestamp
      | Self::User
      | Self::Uid
      | Self::SysContext
      | Self::Contains => FuncPurity::Stable,
      Self::Lower
      | Self::Upper
      | Self::Casefold
      | Self::Length
      | Self::CharLength
      | Self::CharacterLength
      | Self::OctetLength
      | Self::BitLength
      | Self::Substr
      | Self::Substring
      | Self::Position
      | Self::Strpos
      | Self::Reverse
      | Self::Left
      | Self::Right
      | Self::Btrim
      | Self::Trim
      | Self::Ltrim
      | Self::Rtrim
      | Self::StartsWith
      | Self::Ascii
      | Self::Ceil
      | Self::Ceiling
      | Self::Floor
      | Self::Sign
      | Self::Greatest
      | Self::Least
      | Self::Coalesce
      | Self::VecL2Norm
      | Self::VecDims
      | Self::Cardinality
      | Self::ArrayLength
      | Self::JsonbTypeof
      | Self::JsonbArrayLength
      | Self::JsonbContains
      | Self::JsonbExists
      | Self::JsonbExistsAny
      | Self::JsonbExistsAll
      | Self::JsonValid
      | Self::JsonType
      | Self::Crc32
      | Self::ToHex
      | Self::Md5
      | Self::Sha224
      | Self::Sha256
      | Self::Sha384
      | Self::Sha512 => FuncPurity::PureTotal,
      _ => FuncPurity::PureFallible,
    }
  }

  /// Whether the function is deterministic, side-effect-free, and non-throwing.
  pub const fn is_pure_total(self) -> bool {
    matches!(self.purity(), FuncPurity::PureTotal)
  }

  /// Whether the id is an internal pseudo-function that user SQL may not name.
  ///
  /// Internal ids carry a `__` prefix and are selected by the binder from the
  /// argument types. [`FuncId::from_name`] still decodes them from stored
  /// expression bytes, so persisted plans keep resolving after a restart.
  pub const fn is_internal(self) -> bool {
    let name = self.sql_name().as_bytes();
    name.len() >= 2 && name[0] == b'_' && name[1] == b'_'
  }

  /// Whether the function may return a different value on every call.
  pub const fn is_volatile(self) -> bool {
    matches!(
      self,
      Self::Random
        | Self::ClockTimestamp
        | Self::UuidV4
        | Self::UuidV7
        | Self::GenRandomUuid
        | Self::Sleep
        | Self::Notify
        | Self::Sysdate
        | Self::Systimestamp
    )
  }

  /// Ordering operator of a lexicographic row comparison, if `self` is one.
  pub const fn row_cmp_op(self) -> Option<BinaryOp> {
    match self {
      Self::RowLt => Some(BinaryOp::Lt),
      Self::RowLe => Some(BinaryOp::Le),
      Self::RowGt => Some(BinaryOp::Gt),
      Self::RowGe => Some(BinaryOp::Ge),
      _ => None,
    }
  }

  /// Declared argument names used by named-notation calls.
  ///
  /// An empty slice means the function has no named-argument support.
  pub const fn arg_name_li(self) -> &'static [&'static str] {
    match self {
      Self::Substr | Self::Substring => &["string", "start", "count"],
      Self::Position => &["substring", "string"],
      Self::Strpos => &["string", "substring"],
      Self::Replace => &["string", "from", "to"],
      Self::SplitPart => &["string", "delimiter", "field"],
      Self::Btrim | Self::Trim | Self::Ltrim | Self::Rtrim => &["string", "characters"],
      Self::Lpad | Self::Rpad => &["string", "length", "fill"],
      Self::RegexpMatch => &["string", "pattern", "flags"],
      Self::RegexpReplace => &["string", "pattern", "replacement", "flags"],
      Self::RegexpSplitToArray => &["string", "pattern", "flags"],
      Self::DateTrunc => &["field", "source", "time_zone"],
      Self::DateAdd => &["date", "interval"],
      Self::DateSub => &["date", "interval"],
      Self::DatePart | Self::Extract => &["field", "source"],
      Self::ToChar | Self::OracleToChar => &["value", "format"],
      Self::DateFormat => &["date", "format"],
      Self::ToTimestamp => &["seconds"],
      Self::Encode => &["string", "format"],
      Self::Decode => &["string", "format"],
      Self::JsonbGet | Self::JsonbGetText => &["from_json", "key"],
      Self::JsonbGetIndex | Self::JsonbGetIndexText => &["from_json", "index"],
      Self::JsonbSet => &["target", "path", "new_value", "create_if_missing"],
      Self::JsonbInsert => &["target", "path", "new_value", "insert_after"],
      Self::JsonbStripNulls | Self::JsonStripNulls => &["from_json", "strip_in_arrays"],
      Self::JsonbDelete
      | Self::JsonbDeleteKeys
      | Self::JsonbDeleteIndex
      | Self::JsonbDeletePath => &["from_json", "key"],
      _ => &[],
    }
  }

  /// Constant default for an omitted trailing argument, when one is defined.
  pub const fn arg_default(self, index: usize) -> Option<(ExprNode, SqlType)> {
    match (self, index) {
      (Self::JsonbSet, 3) => Some((ExprNode::Bool(true), SqlType::Bool)),
      (Self::JsonbInsert, 3) => Some((ExprNode::Bool(false), SqlType::Bool)),
      (Self::JsonbStripNulls | Self::JsonStripNulls, 1) => {
        Some((ExprNode::Bool(false), SqlType::Bool))
      }
      (Self::Btrim | Self::Trim | Self::Ltrim | Self::Rtrim | Self::Lpad | Self::Rpad, 1)
      | (Self::Lpad | Self::Rpad, 2) => Some((ExprNode::Text(" "), SqlType::Text)),
      (Self::GenerateSeries, 2) => Some((ExprNode::Int4(1), SqlType::Int4)),
      _ => None,
    }
  }
}
