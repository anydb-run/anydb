//! Canonical SQL scalar type identifiers and categories.
//!
//! Defines [`SqlType`] and its dense [`SqlType::type_id`] table in one
//! dependency-free crate shared across every layer.

/// Declares the SQL type enum, its stable dense id and its display name.
macro_rules! sql_type_table {
  ($( $variant:ident => $name:literal, $id:literal; )*) => {
    /// A SQL scalar type supported by anydb.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
    pub enum SqlType {
      $( #[doc = $name] $variant, )*
    }

    impl SqlType {
      /// Every variant in declaration order.
      const ALL: &'static [Self] = &[$(Self::$variant,)*];

      /// Every type in stable declaration order.
      pub fn list() -> impl Iterator<Item = Self> {
        Self::ALL.iter().copied()
      }

      /// Dense engine-neutral identifier, independent of any wire protocol.
      #[inline]
      pub const fn type_id(self) -> u32 {
        match self {
          $( Self::$variant => $id, )*
        }
      }

      /// Reverse of [`SqlType::type_id`].
      #[inline]
      pub const fn from_type_id(raw: u32) -> Option<Self> {
        Some(match raw {
          $( $id => Self::$variant, )*
          _ => return None,
        })
      }

      /// Stable lower-case name used by catalogs and diagnostics.
      pub const fn name(self) -> &'static str {
        match self {
          $( Self::$variant => $name, )*
        }
      }
    }
  };
}

sql_type_table! {
  Bool => "bool", 0;
  Bytea => "bytea", 1;
  Char => "char", 2;
  Name => "name", 3;
  Int8 => "int8", 4;
  Int2 => "int2", 5;
  Int2Vector => "int2vector", 6;
  Int4 => "int4", 7;
  Regproc => "regproc", 8;
  Text => "text", 9;
  Oid => "oid", 10;
  Tid => "tid", 11;
  Xid => "xid", 12;
  Cid => "cid", 13;
  OidVector => "oidvector", 14;
  PgDdlCommand => "pg_ddl_command", 15;
  Json => "json", 16;
  Xml => "xml", 17;
  PgNodeTree => "pg_node_tree", 18;
  Smgr => "smgr", 19;
  TableAmHandler => "table_am_handler", 20;
  IndexAmHandler => "index_am_handler", 21;
  Point => "point", 22;
  Lseg => "lseg", 23;
  Path => "path", 24;
  Box => "box", 25;
  Polygon => "polygon", 26;
  Line => "line", 27;
  Cidr => "cidr", 28;
  Float4 => "float4", 29;
  Float8 => "float8", 30;
  Unknown => "unknown", 31;
  Circle => "circle", 32;
  MacAddr8 => "macaddr8", 33;
  Money => "money", 34;
  MacAddr => "macaddr", 35;
  Inet => "inet", 36;
  AclItem => "aclitem", 37;
  Bpchar => "bpchar", 38;
  Varchar => "varchar", 39;
  Date => "date", 40;
  Time => "time", 41;
  Timestamp => "timestamp", 42;
  TimestampTz => "timestamptz", 43;
  Interval => "interval", 44;
  TimeTz => "timetz", 45;
  Bit => "bit", 46;
  VarBit => "varbit", 47;
  Numeric => "numeric", 48;
  RefCursor => "refcursor", 49;
  Regprocedure => "regprocedure", 50;
  Regoper => "regoper", 51;
  Regoperator => "regoperator", 52;
  Regclass => "regclass", 53;
  Regtype => "regtype", 54;
  Record => "record", 55;
  Cstring => "cstring", 56;
  Any => "any", 57;
  AnyArray => "anyarray", 58;
  Void => "void", 59;
  Trigger => "trigger", 60;
  LanguageHandler => "language_handler", 61;
  Internal => "internal", 62;
  AnyElement => "anyelement", 63;
  AnyNonArray => "anynonarray", 64;
  Uuid => "uuid", 65;
  TxidSnapshot => "txid_snapshot", 66;
  FdwHandler => "fdw_handler", 67;
  PgLsn => "pg_lsn", 68;
  TsmHandler => "tsm_handler", 69;
  PgNdistinct => "pg_ndistinct", 70;
  PgDependency => "pg_dependencies", 71;
  AnyEnum => "anyenum", 72;
  TsVector => "tsvector", 73;
  TsQuery => "tsquery", 74;
  GtsVector => "gtsvector", 75;
  Regconfig => "regconfig", 76;
  Regdictionary => "regdictionary", 77;
  Jsonb => "jsonb", 78;
  AnyRange => "anyrange", 79;
  EventTrigger => "event_trigger", 80;
  Int4Range => "int4range", 81;
  NumRange => "numrange", 82;
  TsRange => "tsrange", 83;
  TsTzRange => "tstzrange", 84;
  DateRange => "daterange", 85;
  Int8Range => "int8range", 86;
  Jsonpath => "jsonpath", 87;
  Regnamespace => "regnamespace", 88;
  Regrole => "regrole", 89;
  Regcollation => "regcollation", 90;
  Int4MultiRange => "int4multirange", 91;
  NumMultiRange => "nummultirange", 92;
  TsMultiRange => "tsmultirange", 93;
  TsTzMultiRange => "tstzmultirange", 94;
  DateMultiRange => "datemultirange", 95;
  Int8MultiRange => "int8multirange", 96;
  PgBrinBloomSummary => "pg_brin_bloom_summary", 97;
  PgBrinMinmaxMultiSummary => "pg_brin_minmax_multi_summary", 98;
  PgMcvList => "pg_mcv_list", 99;
  PgSnapshot => "pg_snapshot", 100;
  Xid8 => "xid8", 101;
  AnyCompatible => "anycompatible", 102;
  AnyCompatibleArray => "anycompatiblearray", 103;
  AnyCompatibleNonArray => "anycompatiblenonarray", 104;
  AnyCompatibleRange => "anycompatiblerange", 105;
  Int1 => "i8", 106;
  Uint1 => "u8", 107;
  Uint2 => "u16", 108;
  Uint4 => "u32", 109;
  Uint8 => "u64", 110;
  Int128 => "i128", 111;
  Uint128 => "u128", 112;
  Vector => "vector", 113;
  Year => "year", 114;
  Set64 => "set64", 115;
  BinaryFloat => "binary_float", 116;
  BinaryDouble => "binary_double", 117;
  Raw => "raw", 118;
  Blob => "blob", 119;
  Clob => "clob", 120;
  BoolArray => "_bool", 121;
  ByteaArray => "_bytea", 122;
  CharArray => "_char", 123;
  NameArray => "_name", 124;
  Int2Array => "_int2", 125;
  Int4Array => "_int4", 126;
  TextArray => "_text", 127;
  OidArray => "_oid", 128;
  XidArray => "_xid", 129;
  CidArray => "_cid", 130;
  BpcharArray => "_bpchar", 131;
  VarcharArray => "_varchar", 132;
  Int8Array => "_int8", 133;
  Float4Array => "_float4", 134;
  Float8Array => "_float8", 135;
  InetArray => "_inet", 136;
  CidrArray => "_cidr", 137;
  MacAddrArray => "_macaddr", 138;
  MacAddr8Array => "_macaddr8", 139;
  TimestampArray => "_timestamp", 140;
  DateArray => "_date", 141;
  TimeArray => "_time", 142;
  TimestampTzArray => "_timestamptz", 143;
  IntervalArray => "_interval", 144;
  NumericArray => "_numeric", 145;
  JsonArray => "_json", 146;
  JsonbArray => "_jsonb", 147;
  BitArray => "_bit", 148;
  VarBitArray => "_varbit", 149;
  UuidArray => "_uuid", 150;
  Int1Array => "_i8", 151;
  Uint1Array => "_u8", 152;
  Uint2Array => "_u16", 153;
  Uint4Array => "_u32", 154;
  Uint8Array => "_u64", 155;
  Int128Array => "_i128", 156;
  Uint128Array => "_u128", 157;
  VectorArray => "_vector", 158;
  YearArray => "_year", 159;
  Set64Array => "_set64", 160;
  BinaryFloatArray => "_binary_float", 161;
  BinaryDoubleArray => "_binary_double", 162;
  RawArray => "_raw", 163;
  BlobArray => "_blob", 164;
  ClobArray => "_clob", 165;
  RecordArray => "_record", 166;
  RegclassArray => "_regclass", 167;
  RegtypeArray => "_regtype", 168;
  RegprocArray => "_regproc", 169;
  RegnamespaceArray => "_regnamespace", 170;
  RegroleArray => "_regrole", 171;
  AclItemArray => "_aclitem", 172;
  Hash16 => "hash16", 173;
  Hash32 => "hash32", 174;
  Hash16Array => "_hash16", 175;
  Hash32Array => "_hash32", 176;
  Citext => "citext", 177;
  Hstore => "hstore", 178;
  CitextArray => "_citext", 179;
  HstoreArray => "_hstore", 180;
}

/// Declares the one-dimensional array type of every arrayable scalar type.
macro_rules! array_type_pair {
  ($( $scalar:ident => $array:ident ),* $(,)?) => {
    /// Whether this is a one-dimensional array type.
    #[inline]
    pub const fn is_array(self) -> bool {
      matches!(self, $(Self::$array)|* | Self::Int2Vector | Self::OidVector)
    }

    /// One-dimensional array type of this scalar type.
    #[inline]
    pub const fn array_of(self) -> Self {
      match self {
        $(Self::$scalar => Self::$array,)*
        $(Self::$array => Self::$array,)*
        Self::Int2Vector => Self::Int2Array,
        Self::OidVector => Self::OidArray,
        _ => Self::AnyArray,
      }
    }

    /// Scalar element type of this array type.
    #[inline]
    pub const fn array_element(self) -> Option<Self> {
      match self {
        $(Self::$array => Some(Self::$scalar),)*
        Self::Int2Vector => Some(Self::Int2),
        Self::OidVector => Some(Self::Oid),
        _ => None,
      }
    }
  };
}

impl SqlType {
  array_type_pair! {
    Bool => BoolArray,
    Bytea => ByteaArray,
    Char => CharArray,
    Name => NameArray,
    Int2 => Int2Array,
    Int4 => Int4Array,
    Text => TextArray,
    Oid => OidArray,
    Xid => XidArray,
    Cid => CidArray,
    Bpchar => BpcharArray,
    Varchar => VarcharArray,
    Int8 => Int8Array,
    Float4 => Float4Array,
    Float8 => Float8Array,
    Inet => InetArray,
    Cidr => CidrArray,
    MacAddr => MacAddrArray,
    MacAddr8 => MacAddr8Array,
    Timestamp => TimestampArray,
    Date => DateArray,
    Time => TimeArray,
    TimestampTz => TimestampTzArray,
    Interval => IntervalArray,
    Numeric => NumericArray,
    Json => JsonArray,
    Jsonb => JsonbArray,
    Bit => BitArray,
    VarBit => VarBitArray,
    Uuid => UuidArray,
    Int1 => Int1Array,
    Uint1 => Uint1Array,
    Uint2 => Uint2Array,
    Uint4 => Uint4Array,
    Uint8 => Uint8Array,
    Int128 => Int128Array,
    Uint128 => Uint128Array,
    Vector => VectorArray,
    Year => YearArray,
    Set64 => Set64Array,
    BinaryFloat => BinaryFloatArray,
    BinaryDouble => BinaryDoubleArray,
    Raw => RawArray,
    Blob => BlobArray,
    Clob => ClobArray,
    Record => RecordArray,
    AclItem => AclItemArray,
    Regclass => RegclassArray,
    Regtype => RegtypeArray,
    Regproc => RegprocArray,
    Regnamespace => RegnamespaceArray,
    Regrole => RegroleArray,
    Hash16 => Hash16Array,
    Hash32 => Hash32Array,
    Citext => CitextArray,
    Hstore => HstoreArray,
  }

  /// Whether the type carries an integer value.
  pub const fn is_integer(self) -> bool {
    matches!(
      self,
      Self::Int8
        | Self::Int2
        | Self::Int4
        | Self::Int1
        | Self::Uint1
        | Self::Uint2
        | Self::Uint4
        | Self::Uint8
        | Self::Int128
        | Self::Uint128
        | Self::Year
    )
  }

  /// Whether the type is numeric.
  pub const fn is_numeric(self) -> bool {
    matches!(
      self,
      Self::Numeric | Self::Float4 | Self::Float8 | Self::BinaryFloat | Self::BinaryDouble
    ) || self.is_integer()
  }
}

/// Generates the exhaustive `sql_type` mapping shared by every scalar
/// representation.
///
/// The table below is the single source of truth for how a scalar variant maps
/// to a [`SqlType`]: `Null` carries no type, `Array` is an `AnyArray` and `Bit`
/// is a `VarBit`. Both this crate's [`crate::Datum`] and the base-layer datum expand
/// this macro, so the two representations cannot drift apart. Every expansion
/// is an exhaustive `match`, so dropping an entry here breaks both
/// representations at compile time, and a new enum variant breaks compilation
/// until the table covers it.
#[macro_export]
macro_rules! impl_datum_sql_type {
  ($datum:ident $(<$lt:lifetime>)?) => {
    impl$(<$lt>)? $datum$(<$lt>)? {
      /// SQL type of a non-null value.
      #[inline]
      pub const fn sql_type(self) -> Option<$crate::SqlType> {
        use $crate::SqlType;

        Some(match self {
          Self::Null => return None,
          Self::Bool(_) => SqlType::Bool,
          Self::Int1(_) => SqlType::Int1,
          Self::Uint1(_) => SqlType::Uint1,
          Self::Int2(_) => SqlType::Int2,
          Self::Uint2(_) => SqlType::Uint2,
          Self::Int4(_) => SqlType::Int4,
          Self::Uint4(_) => SqlType::Uint4,
          Self::Int8(_) => SqlType::Int8,
          Self::Uint8(_) => SqlType::Uint8,
          Self::Int128(_) => SqlType::Int128,
          Self::Uint128(_) => SqlType::Uint128,
          Self::Float4(_) => SqlType::Float4,
          Self::Float8(_) => SqlType::Float8,
          Self::Text(_) => SqlType::Text,
          Self::Bytea(_) => SqlType::Bytea,
          Self::Uuid(_) => SqlType::Uuid,
          Self::Hash16(_) => SqlType::Hash16,
          Self::Hash32(_) => SqlType::Hash32,
          Self::Timestamp(_) => SqlType::Timestamp,
          Self::Date(_) => SqlType::Date,
          Self::Time(_) => SqlType::Time,
          Self::TimeTz(..) => SqlType::TimeTz,
          Self::Interval(_) => SqlType::Interval,
          Self::Vector(_) => SqlType::Vector,
          Self::Oid(_) => SqlType::Oid,
          Self::Jsonb(_) => SqlType::Jsonb,
          Self::Inet(_) => SqlType::Inet,
          Self::Numeric(_) => SqlType::Numeric,
          Self::Array(_) => SqlType::AnyArray,
          Self::MacAddr(_) => SqlType::MacAddr,
          Self::MacAddr8(_) => SqlType::MacAddr8,
          Self::Bit(_) => SqlType::VarBit,
          Self::TsVector(_) => SqlType::TsVector,
          Self::TsQuery(_) => SqlType::TsQuery,
        })
      }
    }
  };
}
