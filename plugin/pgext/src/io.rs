//! Binary send/receive for the fixed-width big-endian wire format.

use anydb_int::ExtInt;
use pgrx::{datum::Internal, pg_extern, pg_sys};

use crate::{
  error,
  scalar::{I8, I128, U8, U16, U32, U64, U128},
};

fn recv_be<T: ExtInt>(input: Internal) -> T {
  // SAFETY: PostgreSQL passes a live `StringInfo` to every typreceive
  // function for the duration of the call.
  let Some(message) = (unsafe { input.get::<pg_sys::StringInfoData>() }) else {
    error::invalid_binary()
  };
  let message = message as *const pg_sys::StringInfoData as pg_sys::StringInfo;
  let mut byte_li = vec![0_u8; T::BYTE_LEN];
  for slot in &mut byte_li {
    // SAFETY: `message` is a valid StringInfo; `pq_getmsgbyte` raises on
    // underflow instead of reading out of bounds.
    *slot = unsafe { pg_sys::pq_getmsgbyte(message) } as u8;
  }
  // SAFETY: `message` is a valid StringInfo; trailing bytes are a protocol
  // error that `pq_getmsgend` reports.
  unsafe { pg_sys::pq_getmsgend(message) };
  T::decode_be(&byte_li).unwrap_or_else(|_| error::invalid_binary())
}

fn send_be<T: ExtInt>(value: T) -> Vec<u8> {
  let mut byte_li = vec![0_u8; T::BYTE_LEN];
  value
    .encode_be(&mut byte_li)
    .unwrap_or_else(|_| error::invalid_binary());
  byte_li
}

macro_rules! define_io {
  ($ty:ident, $core:ty, $recv:ident, $send:ident) => {
    #[pg_extern(immutable, strict, sql = false)]
    pub fn $recv(input: Internal) -> $ty {
      <$ty>::from_core(recv_be::<$core>(input))
    }

    #[pg_extern(immutable, strict, sql = false)]
    pub fn $send(value: $ty) -> Vec<u8> {
      send_be(value.core())
    }
  };
}

define_io!(I8, anydb_int::Int8, i8_recv, i8_send);
define_io!(U8, anydb_int::Uint8, u8_recv, u8_send);
define_io!(U16, anydb_int::Uint16, u16_recv, u16_send);
define_io!(U32, anydb_int::Uint32, u32_recv, u32_send);
define_io!(U64, anydb_int::Uint64, u64_recv, u64_send);
define_io!(I128, anydb_int::Int128, i128_recv, i128_send);
define_io!(U128, anydb_int::Uint128, u128_recv, u128_send);
