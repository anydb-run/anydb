//! The seven PostgreSQL scalar wrappers and their fixed-length ABI.
//!
//! Five types are passed by value in the `Datum`; `i128` and `u128` are
//! 16-byte fixed-length types passed by reference, so their `Datum` holds a
//! pointer to sixteen native-endian bytes.

use core::{
  ffi::CStr,
  fmt::{self, Write as _},
  slice::from_raw_parts,
};

use anydb_int::ExtInt;
use pgrx::{
  PgMemoryContexts, PostgresType,
  callconv::{Arg, ArgAbi, BoxRet, FcInfo},
  datum::{Datum, FromDatum, IntoDatum, UnboxDatum},
  inoutfuncs::InOutFuncs,
  pg_sys, rust_regtypein,
  stringinfo::StringInfo,
};

use crate::{
  error,
  op::{BitValue, IntTarget, IntValue},
};

/// Fixed-width byte count of the 128-bit types.
const WIDE_BYTE_LEN: usize = 16;

macro_rules! impl_common {
  ($ty:ident, $core:ty, $raw:ty, $sql_name:literal) => {
    impl $ty {
      /// Wraps a raw value.
      #[inline]
      pub const fn new(value: $raw) -> Self {
        Self(<$core>::new(value))
      }

      /// Returns the raw value.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0.get()
      }

      /// Returns the shared core value.
      #[inline]
      pub const fn core(self) -> $core {
        self.0
      }

      /// Wraps a shared core value.
      #[inline]
      pub const fn from_core(value: $core) -> Self {
        Self(value)
      }
    }

    impl IntValue for $ty {
      #[inline]
      fn i128_opt(self) -> Option<i128> {
        self.0.to_i128()
      }

      #[inline]
      fn u128_value(self) -> u128 {
        self.0.to_u128().unwrap_or_else(|| error::out_of_range())
      }

      #[inline]
      fn bit_u128(self) -> u128 {
        self.0.get() as u128
      }

      #[inline]
      fn f64_value(self) -> f64 {
        self
          .i128_opt()
          .map_or_else(|| self.u128_value() as f64, |value| value as f64)
      }

      #[inline]
      fn numeric(self) -> pgrx::AnyNumeric {
        match self.i128_opt() {
          Some(value) => pgrx::AnyNumeric::from(value),
          None => pgrx::AnyNumeric::from(self.u128_value()),
        }
      }
    }

    impl IntTarget for $ty {
      #[inline]
      fn from_i128_exact(value: i128) -> Self {
        Self::from_core(<$core>::from_i128(value).unwrap_or_else(|_| error::out_of_range()))
      }

      #[inline]
      fn from_u128_exact(value: u128) -> Self {
        Self::from_core(<$core>::from_u128(value).unwrap_or_else(|_| error::out_of_range()))
      }
    }

    impl BitValue for $ty {
      #[inline]
      fn bit_and(self, rhs: Self) -> Self {
        Self::from_core(self.0.bit_and(rhs.0))
      }

      #[inline]
      fn bit_or(self, rhs: Self) -> Self {
        Self::from_core(self.0.bit_or(rhs.0))
      }

      #[inline]
      fn bit_xor(self, rhs: Self) -> Self {
        Self::from_core(self.0.bit_xor(rhs.0))
      }

      #[inline]
      fn bit_not(self) -> Self {
        Self::from_core(self.0.bit_not())
      }
    }

    impl fmt::Display for $ty {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
      }
    }

    impl From<$raw> for $ty {
      #[inline]
      fn from(value: $raw) -> Self {
        Self(<$core>::new(value))
      }
    }

    impl From<$ty> for $raw {
      #[inline]
      fn from(value: $ty) -> Self {
        value.0.get()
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

    impl InOutFuncs for $ty {
      fn input(input: &CStr) -> Self {
        let text = input.to_string_lossy();
        <$core>::parse_text(text.as_ref()).map_or_else(
          |err| error::parse_input($sql_name, text.as_ref(), err),
          Self,
        )
      }

      fn output(&self, buffer: &mut StringInfo) {
        let _ = write!(buffer, "{self}");
      }
    }
  };
}

macro_rules! impl_by_value_datum {
  ($ty:ident, $core:ty, $raw:ty) => {
    impl IntoDatum for $ty {
      #[inline]
      fn into_datum(self) -> Option<pg_sys::Datum> {
        self
          .0
          .to_i128()
          .map(|value| pg_sys::Datum::from(value as usize))
      }

      #[inline]
      fn type_oid() -> pg_sys::Oid {
        rust_regtypein::<Self>()
      }
    }

    impl FromDatum for $ty {
      #[inline]
      unsafe fn from_polymorphic_datum(
        datum: pg_sys::Datum,
        is_null: bool,
        _typoid: pg_sys::Oid,
      ) -> Option<Self> {
        if is_null {
          None
        } else {
          Some(Self(<$core>::new(datum.value() as $raw)))
        }
      }
    }

    // SAFETY: the datum holds the fixed-width by-value representation described
    // by `typlen` and `typbyval`, so no pointer is dereferenced.
    unsafe impl UnboxDatum for $ty {
      type As<'src> = Self;

      #[inline]
      unsafe fn unbox<'src>(datum: Datum<'src>) -> Self
      where
        Self: 'src,
      {
        Self(<$core>::new(datum.sans_lifetime().value() as $raw))
      }

      #[inline]
      fn can_unbox(typlen: i16, typbyval: bool) -> bool {
        i16::try_from(size_of::<$raw>()).is_ok_and(|len| len == typlen) && typbyval
      }
    }

    // SAFETY: `pg_extern` binds this argument to the SQL type created from
    // `$ty` with `typlen = size_of::<$raw>()` and `typbyval = true`.
    unsafe impl<'fcx> ArgAbi<'fcx> for $ty {
      unsafe fn unbox_arg_unchecked(arg: Arg<'_, 'fcx>) -> Self {
        let index = arg.index();
        // SAFETY: the caller checked that the argument is non-null.
        unsafe {
          arg
            .unbox_arg_using_from_datum()
            .unwrap_or_else(|| pgrx::error!("argument {index} must not be null"))
        }
      }
    }

    // SAFETY: `IntoDatum` returns the fixed-width by-value representation for
    // a non-null scalar; the call frame owns the returned datum.
    unsafe impl BoxRet for $ty {
      unsafe fn box_into<'fcx>(self, fcinfo: &mut FcInfo<'fcx>) -> Datum<'fcx> {
        // SAFETY: `into_datum` never returns `None` for a scalar.
        unsafe {
          fcinfo.return_raw_datum(
            self
              .into_datum()
              .unwrap_or_else(|| pgrx::error!("a fixed-width scalar datum is never null")),
          )
        }
      }
    }
  };
}

macro_rules! impl_by_ref_datum {
  ($ty:ident, $core:ty, $raw:ty) => {
    impl IntoDatum for $ty {
      #[inline]
      fn into_datum(self) -> Option<pg_sys::Datum> {
        let slot = unsafe {
          // SAFETY: `CurrentMemoryContext` is valid on the backend thread and
          // the allocation outlives the call frame.
          PgMemoryContexts::CurrentMemoryContext.palloc_slice::<u8>(WIDE_BYTE_LEN)
        };
        slot.copy_from_slice(&self.get().to_ne_bytes());
        Some(slot.as_ptr().into())
      }

      #[inline]
      fn type_oid() -> pg_sys::Oid {
        rust_regtypein::<Self>()
      }
    }

    impl FromDatum for $ty {
      #[inline]
      unsafe fn from_polymorphic_datum(
        datum: pg_sys::Datum,
        is_null: bool,
        _typoid: pg_sys::Oid,
      ) -> Option<Self> {
        if is_null {
          None
        } else {
          Some(Self(<$core>::new(<$raw>::from_ne_bytes(read_raw(datum)))))
        }
      }
    }

    // SAFETY: the datum is a pointer to the type's sixteen fixed-length bytes.
    unsafe impl UnboxDatum for $ty {
      type As<'src> = Self;

      #[inline]
      unsafe fn unbox<'src>(datum: Datum<'src>) -> Self
      where
        Self: 'src,
      {
        let field = read_raw(datum.sans_lifetime());
        Self(<$core>::new(<$raw>::from_ne_bytes(field)))
      }

      #[inline]
      fn can_unbox(typlen: i16, typbyval: bool) -> bool {
        i16::try_from(WIDE_BYTE_LEN) == Ok(typlen) && !typbyval
      }
    }

    // SAFETY: `pg_extern` binds this argument to the SQL type created from
    // `$ty` with `typlen = 16` and `typbyval = false`.
    unsafe impl<'fcx> ArgAbi<'fcx> for $ty {
      unsafe fn unbox_arg_unchecked(arg: Arg<'_, 'fcx>) -> Self {
        let index = arg.index();
        // SAFETY: the caller checked that the argument is non-null.
        unsafe {
          arg
            .unbox_arg_using_from_datum()
            .unwrap_or_else(|| pgrx::error!("argument {index} must not be null"))
        }
      }
    }

    // SAFETY: `IntoDatum` allocates the fixed-length representation; the call
    // frame owns the returned datum.
    unsafe impl BoxRet for $ty {
      unsafe fn box_into<'fcx>(self, fcinfo: &mut FcInfo<'fcx>) -> Datum<'fcx> {
        // SAFETY: `into_datum` never returns `None` for a scalar.
        unsafe {
          fcinfo.return_raw_datum(
            self
              .into_datum()
              .unwrap_or_else(|| pgrx::error!("a fixed-width scalar datum is never null")),
          )
        }
      }
    }
  };
}

/// Reads the sixteen native-endian bytes of a fixed-length datum.
fn read_raw(datum: pg_sys::Datum) -> [u8; WIDE_BYTE_LEN] {
  // SAFETY: callers pass a datum known to point at sixteen initialized bytes.
  let source = unsafe { from_raw_parts(datum.cast_mut_ptr::<u8>(), WIDE_BYTE_LEN) };
  let mut field = [0_u8; WIDE_BYTE_LEN];
  field.copy_from_slice(source);
  field
}

macro_rules! define_scalar {
  (
    $(value $ty:ident, $core:ty, $raw:ty, $sql_name:literal, $type_sql:literal;)*
    $(ref $wty:ident, $wcore:ty, $wraw:ty, $wsql:literal, $wtype_sql:literal;)*
  ) => {
    $(
      #[doc = concat!("PostgreSQL `", $sql_name, "` value.")]
      #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, PostgresType)]
      #[repr(transparent)]
      #[inoutfuncs]
      #[bikeshed_postgres_type_manually_impl_from_into_datum]
      #[pgrx(sql = $type_sql)]
      pub struct $ty(pub $core);

      impl_common!($ty, $core, $raw, $sql_name);
      impl_by_value_datum!($ty, $core, $raw);
    )*

    $(
      #[doc = concat!("PostgreSQL `", $wsql, "` value.")]
      #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, PostgresType)]
      #[repr(transparent)]
      #[inoutfuncs]
      #[bikeshed_postgres_type_manually_impl_from_into_datum]
      #[pgrx(sql = $wtype_sql)]
      pub struct $wty(pub $wcore);

      impl_common!($wty, $wcore, $wraw, $wsql);
      impl_by_ref_datum!($wty, $wcore, $wraw);
    )*
  };
}

define_scalar! {
  value I8, anydb_int::Int8, i8, "i8", "
CREATE TYPE i8;
CREATE FUNCTION i8_in(cstring) RETURNS i8 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_in_wrapper';
CREATE FUNCTION i8_out(i8) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_out_wrapper';
CREATE FUNCTION i8_recv(internal) RETURNS i8 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_recv_wrapper';
CREATE FUNCTION i8_send(i8) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i8_send_wrapper';
CREATE TYPE i8 (
  INPUT = i8_in,
  OUTPUT = i8_out,
  RECEIVE = i8_recv,
  SEND = i8_send,
  INTERNALLENGTH = 1,
  PASSEDBYVALUE,
  ALIGNMENT = char
);
";
  value U8, anydb_int::Uint8, u8, "u8", "
CREATE TYPE u8;
CREATE FUNCTION u8_in(cstring) RETURNS u8 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_in_wrapper';
CREATE FUNCTION u8_out(u8) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_out_wrapper';
CREATE FUNCTION u8_recv(internal) RETURNS u8 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_recv_wrapper';
CREATE FUNCTION u8_send(u8) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u8_send_wrapper';
CREATE TYPE u8 (
  INPUT = u8_in,
  OUTPUT = u8_out,
  RECEIVE = u8_recv,
  SEND = u8_send,
  INTERNALLENGTH = 1,
  PASSEDBYVALUE,
  ALIGNMENT = char
);
";
  value U16, anydb_int::Uint16, u16, "u16", "
CREATE TYPE u16;
CREATE FUNCTION u16_in(cstring) RETURNS u16 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_in_wrapper';
CREATE FUNCTION u16_out(u16) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_out_wrapper';
CREATE FUNCTION u16_recv(internal) RETURNS u16 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_recv_wrapper';
CREATE FUNCTION u16_send(u16) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u16_send_wrapper';
CREATE TYPE u16 (
  INPUT = u16_in,
  OUTPUT = u16_out,
  RECEIVE = u16_recv,
  SEND = u16_send,
  INTERNALLENGTH = 2,
  PASSEDBYVALUE,
  ALIGNMENT = int2
);
";
  value U32, anydb_int::Uint32, u32, "u32", "
CREATE TYPE u32;
CREATE FUNCTION u32_in(cstring) RETURNS u32 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_in_wrapper';
CREATE FUNCTION u32_out(u32) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_out_wrapper';
CREATE FUNCTION u32_recv(internal) RETURNS u32 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_recv_wrapper';
CREATE FUNCTION u32_send(u32) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u32_send_wrapper';
CREATE TYPE u32 (
  INPUT = u32_in,
  OUTPUT = u32_out,
  RECEIVE = u32_recv,
  SEND = u32_send,
  INTERNALLENGTH = 4,
  PASSEDBYVALUE,
  ALIGNMENT = int4
);
";
  value U64, anydb_int::Uint64, u64, "u64", "
CREATE TYPE u64;
CREATE FUNCTION u64_in(cstring) RETURNS u64 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_in_wrapper';
CREATE FUNCTION u64_out(u64) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_out_wrapper';
CREATE FUNCTION u64_recv(internal) RETURNS u64 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_recv_wrapper';
CREATE FUNCTION u64_send(u64) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u64_send_wrapper';
CREATE TYPE u64 (
  INPUT = u64_in,
  OUTPUT = u64_out,
  RECEIVE = u64_recv,
  SEND = u64_send,
  INTERNALLENGTH = 8,
  PASSEDBYVALUE,
  ALIGNMENT = double
);
";
  ref I128, anydb_int::Int128, i128, "i128", "
CREATE TYPE i128;
CREATE FUNCTION i128_in(cstring) RETURNS i128 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_in_wrapper';
CREATE FUNCTION i128_out(i128) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_out_wrapper';
CREATE FUNCTION i128_recv(internal) RETURNS i128 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_recv_wrapper';
CREATE FUNCTION i128_send(i128) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'i128_send_wrapper';
CREATE TYPE i128 (
  INPUT = i128_in,
  OUTPUT = i128_out,
  RECEIVE = i128_recv,
  SEND = i128_send,
  INTERNALLENGTH = 16,
  ALIGNMENT = double
);
";
  ref U128, anydb_int::Uint128, u128, "u128", "
CREATE TYPE u128;
CREATE FUNCTION u128_in(cstring) RETURNS u128 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_in_wrapper';
CREATE FUNCTION u128_out(u128) RETURNS cstring IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_out_wrapper';
CREATE FUNCTION u128_recv(internal) RETURNS u128 IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_recv_wrapper';
CREATE FUNCTION u128_send(u128) RETURNS bytea IMMUTABLE STRICT LANGUAGE C AS '@MODULE_PATHNAME@', 'u128_send_wrapper';
CREATE TYPE u128 (
  INPUT = u128_in,
  OUTPUT = u128_out,
  RECEIVE = u128_recv,
  SEND = u128_send,
  INTERNALLENGTH = 16,
  ALIGNMENT = double
);
";
}
