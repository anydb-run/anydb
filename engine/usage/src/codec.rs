//! Value codec for [`UsageSlice`] and [`UsageTotal`].
//!
//! The core body is a `#[repr(C)]` `Unaligned` [`zerocopy`] view, so encoding
//! borrows the exact on-disk bytes and decoding reads them in place without a
//! second copy. The field order is an explicit constant, not a raw
//! `size_of::<UsageSlice>()`, so a future field change cannot silently break
//! decoding of existing bills. Byte zero carries the engine tag (or
//! [`ENGINE_TAG_TENANT`]), byte one the format version, bytes two through seven
//! stay reserved zero, and every counter is big-endian.
//!
//! A value is stored as the shared [`anydb_base::EnvelopeWriter`] envelope:
//! `[ver][flags][core_len][core 112 bytes][tlv...]`. The core body stays the v1
//! fixed layout, while a newer writer appends forward-compatible TLV fields
//! after it. Every stored value carries the envelope; a bare core body is not a
//! valid row.

use core::mem::{offset_of, size_of};

use anydb_base::{
  DatabaseId, ENVELOPE_HEADER_LEN, EngineKind, EnvelopeReader, RoleId, TenantId, UsageSlice,
  WireWriter,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U64},
  transmute,
};

use crate::{
  bucket::{UsageCounter, UsageTotal},
  error::{Error, Result},
};

/// Encoded length of one usage value.
pub const USAGE_VALUE_LEN: usize = 112;

/// Envelope version of every newly encoded value.
pub const USAGE_ENVELOPE_VERSION: u8 = 2;

/// Current value format version.
const VALUE_VERSION: u8 = 1;
/// Header bytes two through eight stay reserved zero.
const HEADER_RESERVED_LEN: usize = 6;
/// First byte of the tenant `db_id` and `role_id` reservation.
const TENANT_RESERVED_START: usize = 24;
/// First byte after the tenant reservation.
const TENANT_RESERVED_END: usize = 40;

/// Engine tag reserved for a cross-engine tenant total.
pub const ENGINE_TAG_TENANT: u8 = u8::MAX;

/// Fixed on-disk layout shared by engine slices and tenant totals.
///
/// `db_id` and `role_id` stay zero in a tenant total; the decoder rejects a
/// tenant tag that carries either identifier.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct UsageValueWire {
  engine: u8,
  version: u8,
  reserved: [u8; HEADER_RESERVED_LEN],
  node_id: U64,
  tenant_id: U64,
  db_id: U64,
  role_id: U64,
  sql_cpu_us: U64,
  tikv_cpu_us: U64,
  read_op_cnt: U64,
  write_op_cnt: U64,
  processed_byte_cnt: U64,
  write_byte_cnt: U64,
  net_byte_cnt: U64,
  logical_byte_delta: I64,
  window_start_ms: U64,
}

const _: () = assert!(size_of::<UsageValueWire>() == USAGE_VALUE_LEN);
const _: () = assert!(size_of::<UsageSlice>() == USAGE_VALUE_LEN);

/// Encodes one engine slice into its fixed big-endian representation.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] when the slice names no protocol engine,
/// instead of silently writing a tenant tag for an engine row.
pub fn encode_value(slice: &UsageSlice) -> Result<Vec<u8>> {
  let engine = slice.engine().ok_or(Error::CorruptValue)?;
  Ok(encode_engine_value(engine, slice))
}

/// Encodes one slice whose engine tag the caller already resolved.
///
/// A caller that built the key from an [`EngineKind`] does not need a fallible
/// lookup, so this infallible form keeps the rollup free of swallowed errors.
#[must_use]
pub fn encode_engine_value(engine: EngineKind, slice: &UsageSlice) -> Vec<u8> {
  envelope(&transmute!(UsageValueWire {
    engine: engine as u8,
    version: VALUE_VERSION,
    reserved: [0; HEADER_RESERVED_LEN],
    node_id: U64::new(slice.node_id),
    tenant_id: U64::new(slice.tenant_id),
    db_id: U64::new(slice.db_id),
    role_id: U64::new(slice.role_id),
    sql_cpu_us: U64::new(slice.sql_cpu_us),
    tikv_cpu_us: U64::new(slice.tikv_cpu_us),
    read_op_cnt: U64::new(slice.read_op_cnt),
    write_op_cnt: U64::new(slice.write_op_cnt),
    processed_byte_cnt: U64::new(slice.processed_byte_cnt),
    write_byte_cnt: U64::new(slice.write_byte_cnt),
    net_byte_cnt: U64::new(slice.net_byte_cnt),
    logical_byte_delta: I64::new(slice.logical_byte_delta),
    window_start_ms: U64::new(slice.window_start_ms),
  }))
}

/// Encodes one cross-engine tenant total with the reserved tenant tag.
#[must_use]
pub fn encode_total_value(total: &UsageTotal) -> Vec<u8> {
  envelope(&transmute!(UsageValueWire {
    engine: ENGINE_TAG_TENANT,
    version: VALUE_VERSION,
    reserved: [0; HEADER_RESERVED_LEN],
    node_id: U64::new(total.node_id),
    tenant_id: U64::new(total.tenant_id),
    db_id: U64::new(0),
    role_id: U64::new(0),
    sql_cpu_us: U64::new(total.sql_cpu_us),
    tikv_cpu_us: U64::new(total.tikv_cpu_us),
    read_op_cnt: U64::new(total.read_op_cnt),
    write_op_cnt: U64::new(total.write_op_cnt),
    processed_byte_cnt: U64::new(total.processed_byte_cnt),
    write_byte_cnt: U64::new(total.write_byte_cnt),
    net_byte_cnt: U64::new(total.net_byte_cnt),
    logical_byte_delta: I64::new(total.logical_byte_delta),
    window_start_ms: U64::new(total.window_start_ms),
  }))
}

/// Wraps the fixed v1 core body in the forward-compatible envelope.
fn envelope(core: &[u8; USAGE_VALUE_LEN]) -> Vec<u8> {
  let mut wire = WireWriter::with_capacity(ENVELOPE_HEADER_LEN + USAGE_VALUE_LEN);
  wire.u8(USAGE_ENVELOPE_VERSION);
  wire.u8(0);
  // The core width is the compile-time constant 112, so the u16 cast is exact.
  wire.u16(USAGE_VALUE_LEN as u16);
  wire.buf.extend_from_slice(core);
  wire.buf
}

/// Decodes one engine usage value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] for a wrong length, an unknown version or an
/// engine tag that names no engine.
pub fn decode_value(raw: &[u8]) -> Result<UsageSlice> {
  let buf = checked_buf(raw)?;
  let engine = EngineKind::from_tag(buf.engine).ok_or(Error::CorruptValue)?;
  let mut slice = UsageSlice::new(
    engine,
    buf.node_id.get(),
    TenantId::new(buf.tenant_id.get()),
    DatabaseId::new(buf.db_id.get()),
    RoleId::new(buf.role_id.get()),
  );
  copy_counter(&mut slice, &counter_of(buf));
  slice.window_start_ms = buf.window_start_ms.get();
  Ok(slice)
}

/// Decodes one cross-engine tenant total value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] unless the tag is exactly
/// [`ENGINE_TAG_TENANT`], the version matches, the header reserved bytes and
/// the tenant identity bytes `24..40` are zero.
pub fn decode_total_value(raw: &[u8]) -> Result<UsageTotal> {
  let wire = checked_buf(raw)?;
  if wire.engine != ENGINE_TAG_TENANT || wire.db_id.get() != 0 || wire.role_id.get() != 0 {
    return Err(Error::CorruptValue);
  }
  Ok(UsageTotal::from_counter(
    wire.tenant_id.get(),
    wire.node_id.get(),
    wire.window_start_ms.get(),
    counter_of(wire),
  ))
}

/// Validates the envelope and borrows the fixed core view in place.
fn checked_buf(raw: &[u8]) -> Result<&UsageValueWire> {
  let wire = UsageValueWire::ref_from_bytes(core_body(raw)?).map_err(|_| Error::CorruptValue)?;
  if wire.version != VALUE_VERSION || wire.reserved.iter().any(|&byte| byte != 0) {
    return Err(Error::CorruptValue);
  }
  Ok(wire)
}

/// Returns the 112-byte v1 core body of an enveloped value.
///
/// The core may grow before the first TLV, so the reader takes its known prefix
/// and skips every unknown non-critical trailer item. An unknown critical tag is
/// an error because dropping it would silently change the billed semantics.
fn core_body(raw: &[u8]) -> Result<&[u8]> {
  let mut reader = EnvelopeReader::parse(raw)?;
  if reader.version() < USAGE_ENVELOPE_VERSION {
    return Err(Error::CorruptValue);
  }
  while reader.next_tlv(&[])?.is_some() {}
  reader
    .core()
    .take(USAGE_VALUE_LEN)
    .map_err(|_| Error::CorruptValue)
}

/// Copies the eight counters into one slice.
fn copy_counter(slice: &mut UsageSlice, counter: &UsageCounter) {
  slice.sql_cpu_us = counter.sql_cpu_us;
  slice.tikv_cpu_us = counter.tikv_cpu_us;
  slice.read_op_cnt = counter.read_op_cnt;
  slice.write_op_cnt = counter.write_op_cnt;
  slice.processed_byte_cnt = counter.processed_byte_cnt;
  slice.write_byte_cnt = counter.write_byte_cnt;
  slice.net_byte_cnt = counter.net_byte_cnt;
  slice.logical_byte_delta = counter.logical_byte_delta;
}

/// Reads the eight counters of one value.
fn counter_of(buf: &UsageValueWire) -> UsageCounter {
  UsageCounter {
    sql_cpu_us: buf.sql_cpu_us.get(),
    tikv_cpu_us: buf.tikv_cpu_us.get(),
    read_op_cnt: buf.read_op_cnt.get(),
    write_op_cnt: buf.write_op_cnt.get(),
    processed_byte_cnt: buf.processed_byte_cnt.get(),
    write_byte_cnt: buf.write_byte_cnt.get(),
    net_byte_cnt: buf.net_byte_cnt.get(),
    logical_byte_delta: buf.logical_byte_delta.get(),
  }
}

// The tenant reservation documents the exact wire span of `db_id` and
// `role_id`, so a field reorder breaks the build instead of the bills.
const _: () = assert!(offset_of!(UsageValueWire, db_id) == TENANT_RESERVED_START);
const _: () = assert!(offset_of!(UsageValueWire, sql_cpu_us) == TENANT_RESERVED_END);
