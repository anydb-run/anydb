//! Fixed-width binary hash SQL type declaration macros.

macro_rules! define_hash_type {
  (
    ty = $ty:ident,
    core = $core:path,
    bytes = $bytes:literal,
    sql = $sql:literal,
    type_sql = $type_sql:literal,
    recv = $recv_fn:ident,
    send = $send_fn:ident,
    lt = $lt_fn:ident,
    le = $le_fn:ident,
    eq = $eq_fn:ident,
    ne = $ne_fn:ident,
    ge = $ge_fn:ident,
    gt = $gt_fn:ident,
    cmp = $cmp_fn:ident,
    smaller = $smaller_fn:ident,
    larger = $larger_fn:ident,
    hash = $hash_fn:ident,
    hash_ext = $hash_ext_fn:ident,
    octet_len = $octet_len_fn:ident,
    length = $length_fn:ident,
    from_bytea = $from_bytea_fn:ident,
    to_bytea = $to_bytea_fn:ident $(,)?
  ) => {
    #[doc = concat!("PostgreSQL fixed-width `", $sql, "` binary hash value.")]
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, PostgresType)]
    #[repr(transparent)]
    #[inoutfuncs]
    #[bikeshed_postgres_type_manually_impl_from_into_datum]
    #[pgrx(sql = $type_sql)]
    pub struct $ty(pub $core);

    impl $ty {
      /// Wraps a raw byte array.
      #[inline]
      pub const fn new(raw: [u8; $bytes]) -> Self {
        Self(<$core>::new(raw))
      }

      /// Borrows the raw byte array.
      #[inline]
      pub const fn as_bytes(&self) -> &[u8; $bytes] {
        self.0.as_bytes()
      }

      /// Unwraps the inner core value.
      #[inline]
      pub const fn core(self) -> $core {
        self.0
      }

      /// Wraps a core value.
      #[inline]
      pub const fn from_core(value: $core) -> Self {
        Self(value)
      }
    }

    impl ::core::fmt::Display for $ty {
      #[inline]
      fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
        ::core::fmt::Display::fmt(&self.0, f)
      }
    }

    impl From<[u8; $bytes]> for $ty {
      #[inline]
      fn from(raw: [u8; $bytes]) -> Self {
        Self(<$core>::new(raw))
      }
    }

    impl From<$ty> for [u8; $bytes] {
      #[inline]
      fn from(value: $ty) -> Self {
        value.0.into_bytes()
      }
    }

    impl From<$core> for $ty {
      #[inline]
      fn from(value: $core) -> Self {
        Self(value)
      }
    }

    impl From<$ty> for $core {
      #[inline]
      fn from(value: $ty) -> Self {
        value.0
      }
    }

    impl ::pgrx::inoutfuncs::InOutFuncs for $ty {
      fn input(input: &::core::ffi::CStr) -> Self {
        let raw = input.to_bytes();
        <$core>::parse_bytes_hex(raw).map(Self).unwrap_or_else(|_| {
          $crate::error::invalid_hash_text($sql, input.to_string_lossy().as_ref())
        })
      }

      fn output(&self, buffer: &mut ::pgrx::stringinfo::StringInfo) {
        let mut out = [0_u8; $bytes * 2 + 2];
        let written = self.0.write_pg_hex_buf(&mut out);
        if let Ok(text) = ::core::str::from_utf8(&out[..written]) {
          buffer.push_str(text);
        }
      }
    }

    define_fixed_datum_abi!($ty, $core, $bytes);

    #[pgrx::pg_extern(immutable, strict, parallel_safe, sql = false)]
    pub fn $recv_fn(input: ::pgrx::datum::Internal) -> $ty {
      $ty::new($crate::common::recv_fixed::<$bytes>(input))
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe, sql = false)]
    pub fn $send_fn(value: $ty) -> Vec<u8> {
      value.0.as_slice().to_vec()
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<)]
    #[pgrx::negator(>=)]
    #[pgrx::commutator(>)]
    #[pgrx::restrict(scalarltsel)]
    #[pgrx::join(scalarltjoinsel)]
    fn $lt_fn(left: $ty, right: $ty) -> bool {
      left.0 < right.0
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<=)]
    #[pgrx::negator(>)]
    #[pgrx::commutator(>=)]
    #[pgrx::restrict(scalarltsel)]
    #[pgrx::join(scalarltjoinsel)]
    fn $le_fn(left: $ty, right: $ty) -> bool {
      left.0 <= right.0
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(=)]
    #[pgrx::negator(<>)]
    #[pgrx::commutator(=)]
    #[pgrx::restrict(eqsel)]
    #[pgrx::join(eqjoinsel)]
    #[pgrx::hashes]
    #[pgrx::merges]
    fn $eq_fn(left: $ty, right: $ty) -> bool {
      left.0 == right.0
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(<>)]
    #[pgrx::negator(=)]
    #[pgrx::commutator(<>)]
    #[pgrx::restrict(neqsel)]
    #[pgrx::join(neqjoinsel)]
    fn $ne_fn(left: $ty, right: $ty) -> bool {
      left.0 != right.0
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(>=)]
    #[pgrx::negator(<)]
    #[pgrx::commutator(<=)]
    #[pgrx::restrict(scalargtsel)]
    #[pgrx::join(scalargtjoinsel)]
    fn $ge_fn(left: $ty, right: $ty) -> bool {
      left.0 >= right.0
    }

    #[pgrx::pg_operator(immutable, parallel_safe, strict)]
    #[pgrx::opname(>)]
    #[pgrx::negator(<=)]
    #[pgrx::commutator(<)]
    #[pgrx::restrict(scalargtsel)]
    #[pgrx::join(scalargtjoinsel)]
    fn $gt_fn(left: $ty, right: $ty) -> bool {
      left.0 > right.0
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $cmp_fn(left: $ty, right: $ty) -> i32 {
      $crate::common::ord_i32(left.0.cmp(&right.0))
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $smaller_fn(left: $ty, right: $ty) -> $ty {
      if left.0 < right.0 { left } else { right }
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $larger_fn(left: $ty, right: $ty) -> $ty {
      if left.0 > right.0 { left } else { right }
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $hash_fn(value: $ty) -> i32 {
      $crate::common::hash_bytes_i32(value.0.as_slice())
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe)]
    fn $hash_ext_fn(value: $ty, seed: i64) -> i64 {
      $crate::common::hash_bytes_extended_i64(value.0.as_slice(), seed)
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe, name = "octet_length")]
    fn $octet_len_fn(_value: $ty) -> i32 {
      $bytes
    }

    #[pgrx::pg_extern(immutable, strict, parallel_safe, name = "length")]
    fn $length_fn(_value: $ty) -> i32 {
      $bytes
    }

    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $from_bytea_fn(value: &[u8]) -> $ty {
      <$core>::from_slice(value)
        .map($ty)
        .unwrap_or_else(|_| $crate::error::invalid_hash_len($sql, $bytes, value.len()))
    }

    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $to_bytea_fn(value: $ty) -> Vec<u8> {
      value.0.as_slice().to_vec()
    }
  };
}

macro_rules! define_hash_uuid_cast {
  ($ty:ident, $from_uuid_fn:ident, $to_uuid_fn:ident) => {
    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $from_uuid_fn(value: ::pgrx::Uuid) -> $ty {
      $ty::new(*value.as_bytes())
    }

    #[pgrx::pg_cast(assignment, immutable, strict, parallel_safe)]
    fn $to_uuid_fn(value: $ty) -> ::pgrx::Uuid {
      ::pgrx::Uuid::from_bytes(*value.as_bytes())
    }
  };
}
