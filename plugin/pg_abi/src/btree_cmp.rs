//! PostgreSQL core comparison/conversion shims referenced by `btree_gin` operator classes.
//!
//! `btree_gin` keeps static `PGFunction` tables of core comparison functions, so loading the
//! upstream module resolves these symbols eagerly even though the AnyDB host never executes
//! the GIN operator classes itself. Each shim follows the upstream semantics closely enough
//! to be safely callable: signed integer, IEEE-754 total order, byte-wise text/name, PG epoch
//! date/timestamp arithmetic, and the finite `numeric` comparison.
//!
//! The exported shims live here; their decoding helpers live in [`util`].

use core::{
  ffi::{c_char, c_int},
  hint::black_box,
  slice::from_raw_parts,
};

use crate::{
  abi_type::{CallInfoFrame, FmgrInfo, FunctionCallInfoBaseData, PgDatum, PgOid, PgV1Fn},
  error_shim::raise_pg_error,
  ffi::ffi_guard,
};

mod util;

use self::util::{
  INTERVAL_DAYS_PER_MONTH, PgTimeTz, SqlInterval, USECS_PER_DAY, arg, arg_bool, arg_i16, arg_i32,
  arg_i64, arg_ptr, bpchar_cmp, byte_struct_cmp, float8_cmp, inet_cmp, inet_from_cstring, name_cmp,
  name_text_cmp, numeric_value_cmp, ret_i32, ret_i64, varbit_cmp, varbit_from_cstring, varlena_cmp,
};

/// Generates one exported PostgreSQL V1 shim behind the FFI panic barrier.
macro_rules! v1_shim {
  ($rust_name:ident, $c_name:literal, |$fc:ident| $body:expr) => {
    /// PostgreSQL V1 compatibility shim.
    ///
    /// # Safety
    /// `fcinfo` must point to a live PostgreSQL V1 call frame.
    #[unsafe(export_name = $c_name)]
    pub unsafe extern "C" fn $rust_name(fcinfo: *mut FunctionCallInfoBaseData) -> PgDatum {
      ffi_guard(0, || {
        if fcinfo.is_null() {
          return 0;
        }
        let $fc = fcinfo;
        // SAFETY: Caller guarantees a valid call frame with the expected argument count.
        unsafe { $body }
      })
    }
  };
}

v1_shim!(btint2cmp, "btint2cmp", |fc| {
  ret_i32(arg_i16(fc, 0).cmp(&arg_i16(fc, 1)) as i32)
});
v1_shim!(btint4cmp, "btint4cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(btint8cmp, "btint8cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint24cmp, "btint24cmp", |fc| {
  ret_i32((arg_i16(fc, 0) as i32).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(btint42cmp, "btint42cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&(arg_i16(fc, 1) as i32)) as i32)
});
v1_shim!(btint28cmp, "btint28cmp", |fc| {
  ret_i32((arg_i16(fc, 0) as i64).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint82cmp, "btint82cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&(arg_i16(fc, 1) as i64)) as i32)
});
v1_shim!(btint48cmp, "btint48cmp", |fc| {
  ret_i32((arg_i32(fc, 0) as i64).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(btint84cmp, "btint84cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&(arg_i32(fc, 1) as i64)) as i32)
});
v1_shim!(btboolcmp, "btboolcmp", |fc| {
  ret_i32(arg_bool(fc, 0).cmp(&arg_bool(fc, 1)) as i32)
});
v1_shim!(btcharcmp, "btcharcmp", |fc| {
  // `char` ("char") comparison is unsigned in PostgreSQL (`nbtcompare.c`).
  ret_i32((arg(fc, 0) as u8).cmp(&(arg(fc, 1) as u8)) as i32)
});
v1_shim!(btoidcmp, "btoidcmp", |fc| {
  ret_i32((arg(fc, 0) as u32).cmp(&(arg(fc, 1) as u32)) as i32)
});
v1_shim!(cash_cmp, "cash_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(date_cmp, "date_cmp", |fc| {
  ret_i32(arg_i32(fc, 0).cmp(&arg_i32(fc, 1)) as i32)
});
v1_shim!(time_cmp, "time_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamp_cmp, "timestamp_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamptz_cmp, "timestamptz_cmp", |fc| {
  ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timetz_cmp, "timetz_cmp", |fc| {
  let left = arg_ptr(fc, 0).cast::<PgTimeTz>();
  let right = arg_ptr(fc, 1).cast::<PgTimeTz>();
  if left.is_null() || right.is_null() {
    return 0;
  }
  let (left, right) = (&*left, &*right);
  // Primary sort is by true (GMT-equivalent) time, then by zone offset.
  let left_gmt = left.time.saturating_add(i64::from(left.zone) * 1_000_000);
  let right_gmt = right.time.saturating_add(i64::from(right.zone) * 1_000_000);
  let order = left_gmt.cmp(&right_gmt).then(left.zone.cmp(&right.zone));
  ret_i32(order as i32)
});
v1_shim!(interval_cmp, "interval_cmp", |fc| {
  let left = arg_ptr(fc, 0).cast::<SqlInterval>();
  let right = arg_ptr(fc, 1).cast::<SqlInterval>();
  if left.is_null() || right.is_null() {
    return 0;
  }
  let span = |value: &SqlInterval| -> i128 {
    value.time as i128
      + value.day as i128 * USECS_PER_DAY as i128
      + value.month as i128 * INTERVAL_DAYS_PER_MONTH * USECS_PER_DAY as i128
  };
  ret_i32(span(&*left).cmp(&span(&*right)) as i32)
});
v1_shim!(date_cmp_timestamp, "date_cmp_timestamp", |fc| {
  let date_usecs = (arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(date_usecs.cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(date_cmp_timestamptz, "date_cmp_timestamptz", |fc| {
  let date_usecs = (arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(date_usecs.cmp(&arg_i64(fc, 1)) as i32)
});
v1_shim!(timestamp_cmp_date, "timestamp_cmp_date", |fc| {
  let date_usecs = (arg_i32(fc, 1) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(arg_i64(fc, 0).cmp(&date_usecs) as i32)
});
v1_shim!(timestamptz_cmp_date, "timestamptz_cmp_date", |fc| {
  let date_usecs = (arg_i32(fc, 1) as i64).saturating_mul(USECS_PER_DAY);
  ret_i32(arg_i64(fc, 0).cmp(&date_usecs) as i32)
});
v1_shim!(
  timestamp_cmp_timestamptz,
  "timestamp_cmp_timestamptz",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(
  timestamp_cmp_timestamptz_internal,
  "timestamp_cmp_timestamptz_internal",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(
  timestamptz_cmp_timestamp,
  "timestamptz_cmp_timestamp",
  |fc| ret_i32(arg_i64(fc, 0).cmp(&arg_i64(fc, 1)) as i32)
);
v1_shim!(date2timestamp_safe, "date2timestamp_safe", |fc| {
  ret_i64((arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY))
});
v1_shim!(date2timestamptz_safe, "date2timestamptz_safe", |fc| {
  ret_i64((arg_i32(fc, 0) as i64).saturating_mul(USECS_PER_DAY))
});
v1_shim!(timestamp2date_safe, "timestamp2date_safe", |fc| {
  ret_i32((arg_i64(fc, 0).div_euclid(USECS_PER_DAY)) as i32)
});
v1_shim!(
  timestamp2timestamptz_safe,
  "timestamp2timestamptz_safe",
  |fc| ret_i64(arg_i64(fc, 0))
);
v1_shim!(timestamptz2date_safe, "timestamptz2date_safe", |fc| {
  ret_i32((arg_i64(fc, 0).div_euclid(USECS_PER_DAY)) as i32)
});
v1_shim!(
  timestamptz2timestamp_safe,
  "timestamptz2timestamp_safe",
  |fc| ret_i64(arg_i64(fc, 0))
);
v1_shim!(btfloat4cmp, "btfloat4cmp", |fc| {
  let left = f32::from_bits(arg(fc, 0) as u32);
  let right = f32::from_bits(arg(fc, 1) as u32);
  ret_i32(float8_cmp(f64::from(left), f64::from(right)))
});
v1_shim!(btfloat8cmp, "btfloat8cmp", |fc| {
  let left = f64::from_bits(arg(fc, 0) as u64);
  let right = f64::from_bits(arg(fc, 1) as u64);
  ret_i32(float8_cmp(left, right))
});
v1_shim!(btfloat48cmp, "btfloat48cmp", |fc| {
  let left = f64::from(f32::from_bits(arg(fc, 0) as u32));
  let right = f64::from_bits(arg(fc, 1) as u64);
  ret_i32(float8_cmp(left, right))
});
v1_shim!(btfloat84cmp, "btfloat84cmp", |fc| {
  let left = f64::from_bits(arg(fc, 0) as u64);
  let right = f64::from(f32::from_bits(arg(fc, 1) as u32));
  ret_i32(float8_cmp(left, right))
});
v1_shim!(bttextcmp, "bttextcmp", |fc| {
  ret_i32(varlena_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bpcharcmp, "bpcharcmp", |fc| {
  ret_i32(bpchar_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(byteacmp, "byteacmp", |fc| {
  ret_i32(varlena_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(btnamecmp, "btnamecmp", |fc| {
  ret_i32(name_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(btnametextcmp, "btnametextcmp", |fc| {
  ret_i32(name_text_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), true))
});
v1_shim!(bttextnamecmp, "bttextnamecmp", |fc| {
  ret_i32(name_text_cmp(arg_ptr(fc, 1), arg_ptr(fc, 0), false))
});
v1_shim!(uuid_cmp, "uuid_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 16))
});
v1_shim!(macaddr_cmp, "macaddr_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 6))
});
v1_shim!(macaddr8_cmp, "macaddr8_cmp", |fc| {
  ret_i32(byte_struct_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1), 8))
});
v1_shim!(network_cmp, "network_cmp", |fc| {
  ret_i32(inet_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(enum_cmp, "enum_cmp", |fc| {
  ret_i32((arg(fc, 0) as u32).cmp(&(arg(fc, 1) as u32)) as i32)
});
v1_shim!(numeric_cmp, "numeric_cmp", |fc| {
  ret_i32(numeric_value_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bitcmp, "bitcmp", |fc| {
  ret_i32(varbit_cmp(arg_ptr(fc, 0), arg_ptr(fc, 1)))
});
v1_shim!(bit_in, "bit_in", |fc| {
  varbit_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});
v1_shim!(varbit_in, "varbit_in", |fc| {
  varbit_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});
v1_shim!(inet_in, "inet_in", |fc| {
  inet_from_cstring(arg_ptr(fc, 0).cast::<c_char>())
});

/// Exported PostgreSQL `pg_mbcliplen`: largest UTF-8-safe prefix length within `limit`.
///
/// # Safety
/// `str` must point to `len` readable bytes.
#[unsafe(export_name = "pg_mbcliplen")]
pub unsafe extern "C" fn pg_mbcliplen(str: *const c_char, len: c_int, limit: c_int) -> c_int {
  ffi_guard(0, || {
    if str.is_null() || len <= 0 || limit <= 0 {
      return 0;
    }
    let Ok(len) = usize::try_from(len) else {
      return 0;
    };
    let Ok(mut clip) = usize::try_from(limit) else {
      return 0;
    };
    if clip > len {
      clip = len;
    }
    // SAFETY: `str` points to `len` readable bytes; stop at NUL and back off to a UTF-8 boundary.
    let bytes = unsafe { from_raw_parts(str.cast::<u8>(), len) };
    if let Some(nul) = bytes[..clip.min(len)].iter().position(|&byte| byte == 0) {
      return c_int::try_from(nul).unwrap_or(0);
    }
    while clip > 0 && bytes.get(clip).is_some_and(|byte| byte & 0xC0 == 0x80) {
      clip -= 1;
    }
    c_int::try_from(clip).unwrap_or(0)
  })
}

/// Exported PostgreSQL 19 `CallerFInfoFunctionCall2`.
///
/// PG 19 declares `(PGFunction func, FmgrInfo *flinfo, Oid collation, Datum arg1, Datum arg2)`;
/// the callee is invoked directly through `func`, never through the bytes of `flinfo`.
///
/// # Safety
/// `func` must be a valid V1 function taking two datums; `flinfo` must be valid or null.
#[unsafe(export_name = "CallerFInfoFunctionCall2")]
pub unsafe extern "C" fn caller_finfo_function_call_2(
  func: PgV1Fn,
  flinfo: *mut FmgrInfo,
  collation: PgOid,
  arg1: PgDatum,
  arg2: PgDatum,
) -> PgDatum {
  ffi_guard(0, || {
    let mut local_finfo = if flinfo.is_null() {
      FmgrInfo::default()
    } else {
      // SAFETY: Caller guarantees a readable `FmgrInfo` when non-null.
      unsafe { *flinfo }
    };
    let Some(mut frame) = CallInfoFrame::new(&mut local_finfo, 2, collation) else {
      // SAFETY: Raised inside the enclosing C trampoline frame.
      unsafe { raise_pg_error("XX000", "CallerFInfoFunctionCall2 argument overflow") };
    };
    frame.base.flinfo = flinfo;
    frame.set_arg(0, arg1, false);
    frame.set_arg(1, arg2, false);
    // SAFETY: Calls `func` directly with a valid two-argument frame.
    let result = unsafe { func(frame.as_fcinfo_ptr()) };
    if frame.base.isnull {
      // SAFETY: PostgreSQL fmgr raises when a non-void function returns NULL.
      unsafe { raise_pg_error("XX000", "function returned NULL result") };
    }
    result
  })
}

/// Anchors every exported `btree_gin` comparison symbol against `--gc-sections`.
pub fn ensure_symbol_link() {
  let addr_li = [
    btint2cmp as *const () as usize,
    btint4cmp as *const () as usize,
    btint8cmp as *const () as usize,
    btint24cmp as *const () as usize,
    btint42cmp as *const () as usize,
    btint28cmp as *const () as usize,
    btint82cmp as *const () as usize,
    btint48cmp as *const () as usize,
    btint84cmp as *const () as usize,
    btboolcmp as *const () as usize,
    btcharcmp as *const () as usize,
    btoidcmp as *const () as usize,
    cash_cmp as *const () as usize,
    date_cmp as *const () as usize,
    time_cmp as *const () as usize,
    timestamp_cmp as *const () as usize,
    timestamptz_cmp as *const () as usize,
    timetz_cmp as *const () as usize,
    interval_cmp as *const () as usize,
    date_cmp_timestamp as *const () as usize,
    date_cmp_timestamptz as *const () as usize,
    timestamp_cmp_date as *const () as usize,
    timestamptz_cmp_date as *const () as usize,
    timestamp_cmp_timestamptz as *const () as usize,
    timestamp_cmp_timestamptz_internal as *const () as usize,
    timestamptz_cmp_timestamp as *const () as usize,
    date2timestamp_safe as *const () as usize,
    date2timestamptz_safe as *const () as usize,
    timestamp2date_safe as *const () as usize,
    timestamp2timestamptz_safe as *const () as usize,
    timestamptz2date_safe as *const () as usize,
    timestamptz2timestamp_safe as *const () as usize,
    btfloat4cmp as *const () as usize,
    btfloat8cmp as *const () as usize,
    btfloat48cmp as *const () as usize,
    btfloat84cmp as *const () as usize,
    bttextcmp as *const () as usize,
    bpcharcmp as *const () as usize,
    byteacmp as *const () as usize,
    btnamecmp as *const () as usize,
    btnametextcmp as *const () as usize,
    bttextnamecmp as *const () as usize,
    uuid_cmp as *const () as usize,
    macaddr_cmp as *const () as usize,
    macaddr8_cmp as *const () as usize,
    network_cmp as *const () as usize,
    enum_cmp as *const () as usize,
    numeric_cmp as *const () as usize,
    bitcmp as *const () as usize,
    bit_in as *const () as usize,
    varbit_in as *const () as usize,
    inet_in as *const () as usize,
    pg_mbcliplen as *const () as usize,
    caller_finfo_function_call_2 as *const () as usize,
  ];
  let _ = black_box(addr_li);
}
