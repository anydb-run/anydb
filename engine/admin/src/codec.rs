//! Compact binary envelope codecs for `<prefix>_sys` tables 212, 213 and 214.
//!
//! Every persisted payload uses [`anydb_catalog::wire`]'s forward-compatible
//! envelope (`[ver: u8][flags: u8][core_len: u16_be][core][tlv...]`) so newer
//! writers can append core fields or optional TLVs without breaking older
//! readers.

use anydb_catalog::wire::{EnvelopeReader, EnvelopeWriter, Reader, Writer};

use crate::{
  error::{Error, Result},
  model::{
    Bill, BillStatus, Decimal, Money, Payment, UsageDetail, UsageGapStatus, UsageManifest,
    UsageReading, UsageVersion, UserBill,
  },
};

/// Current envelope format version for tables 212/213/214.
pub const CODEC_VERSION: u8 = 1;

/// Upper bound on participant user entries decoded from one manifest.
const MAX_MANIFEST_USER_CNT: usize = 1_000_000;
/// Upper bound on per-user breakdown entries decoded from one bill.
const MAX_BILL_USER_CNT: usize = 1_000_000;

#[inline]
fn corrupt<E>(_: E) -> Error {
  Error::Corrupt
}

#[inline]
fn encode_gap(w: &mut Writer, gap: UsageGapStatus) {
  let tag = match gap {
    UsageGapStatus::Confirmed => 0_u8,
    UsageGapStatus::Missing => 1_u8,
    UsageGapStatus::Unconfirmed => 2_u8,
  };
  w.u8(tag);
}

#[inline]
fn decode_gap(r: &mut Reader<'_>) -> Result<UsageGapStatus> {
  match r.u8().map_err(corrupt)? {
    0 => Ok(UsageGapStatus::Confirmed),
    1 => Ok(UsageGapStatus::Missing),
    2 => Ok(UsageGapStatus::Unconfirmed),
    _ => Err(Error::Corrupt),
  }
}

fn encode_reading(w: &mut Writer, reading: UsageReading) {
  w.u64(reading.as_of_ms);
  w.u128(reading.cpu_us);
  w.u64(reading.storage_byte);
  w.u128(reading.storage_byte_day);
  encode_gap(w, reading.gap);
}

fn decode_reading(r: &mut Reader<'_>) -> Result<UsageReading> {
  Ok(UsageReading {
    as_of_ms: r.u64().map_err(corrupt)?,
    cpu_us: r.u128().map_err(corrupt)?,
    storage_byte: r.u64().map_err(corrupt)?,
    storage_byte_day: r.u128().map_err(corrupt)?,
    gap: decode_gap(r)?,
  })
}

fn encode_bill_status(w: &mut Writer, status: BillStatus) {
  let tag = match status {
    BillStatus::Pending => 0_u8,
    BillStatus::Zero => 1_u8,
    BillStatus::Priced => 2_u8,
  };
  w.u8(tag);
}

fn decode_bill_status(r: &mut Reader<'_>) -> Result<BillStatus> {
  match r.u8().map_err(corrupt)? {
    0 => Ok(BillStatus::Pending),
    1 => Ok(BillStatus::Zero),
    2 => Ok(BillStatus::Priced),
    _ => Err(Error::Corrupt),
  }
}

fn encode_decimal(w: &mut Writer, value: &Decimal) -> Result<()> {
  w.text(value.as_str()).map_err(corrupt)
}

fn decode_decimal(r: &mut Reader<'_>) -> Result<Decimal> {
  let raw = r.str_ref().map_err(corrupt)?;
  Decimal::new(raw).map_err(corrupt)
}

fn encode_opt_decimal(w: &mut Writer, value: Option<&Decimal>) -> Result<()> {
  match value {
    Some(dec) => {
      w.u8(1);
      encode_decimal(w, dec)
    }
    None => {
      w.u8(0);
      Ok(())
    }
  }
}

fn decode_opt_decimal(r: &mut Reader<'_>) -> Result<Option<Decimal>> {
  match r.u8().map_err(corrupt)? {
    0 => Ok(None),
    1 => decode_decimal(r).map(Some),
    _ => Err(Error::Corrupt),
  }
}

fn encode_money(w: &mut Writer, money: &Money) -> Result<()> {
  w.text(&money.currency).map_err(corrupt)?;
  encode_decimal(w, &money.amount)
}

fn decode_money(r: &mut Reader<'_>) -> Result<Money> {
  Ok(Money {
    currency: r.str_ref().map_err(corrupt)?.to_owned(),
    amount: decode_decimal(r)?,
  })
}

fn encode_opt_money(w: &mut Writer, money: Option<&Money>) -> Result<()> {
  match money {
    Some(value) => {
      w.u8(1);
      encode_money(w, value)
    }
    None => {
      w.u8(0);
      Ok(())
    }
  }
}

fn decode_opt_money(r: &mut Reader<'_>) -> Result<Option<Money>> {
  match r.u8().map_err(corrupt)? {
    0 => Ok(None),
    1 => decode_money(r).map(Some),
    _ => Err(Error::Corrupt),
  }
}

fn encode_version(w: &mut Writer, version: UsageVersion) {
  w.u64(version.source);
  w.u64(version.org);
  w.u32(version.month);
  w.u64(version.as_of_ms);
  w.u64(version.revision);
}

fn decode_version(r: &mut Reader<'_>) -> Result<UsageVersion> {
  Ok(UsageVersion {
    source: r.u64().map_err(corrupt)?,
    org: r.u64().map_err(corrupt)?,
    month: r.u32().map_err(corrupt)?,
    as_of_ms: r.u64().map_err(corrupt)?,
    revision: r.u64().map_err(corrupt)?,
  })
}

fn open_envelope(raw: &[u8]) -> Result<EnvelopeReader<'_>> {
  let env = EnvelopeReader::parse(raw).map_err(corrupt)?;
  env.expect_ver(CODEC_VERSION).map_err(corrupt)?;
  Ok(env)
}

fn drain_tlvs(env: &mut EnvelopeReader<'_>) -> Result<()> {
  while env.next_tlv(&[]).map_err(corrupt)?.is_some() {}
  Ok(())
}

/// Encodes one [`UsageManifest`] into a versioned binary envelope.
pub fn encode_usage_manifest(manifest: &UsageManifest) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  core.text(&manifest.name).map_err(corrupt)?;
  match manifest.usage {
    Some(reading) => {
      core.u8(1);
      encode_reading(core, reading);
    }
    None => core.u8(0),
  }
  let user_cnt = u32::try_from(manifest.user_li.len()).map_err(corrupt)?;
  core.u32(user_cnt);
  for &uid in &manifest.user_li {
    core.u64(uid);
  }
  core.u64(manifest.source);
  core.u64(manifest.revision);
  env.finish().map_err(corrupt)
}

/// Decodes one [`UsageManifest`] from a versioned binary envelope.
pub fn decode_usage_manifest(raw: &[u8]) -> Result<UsageManifest> {
  let mut env = open_envelope(raw)?;
  let mut r = Reader::from_wire(*env.core());
  let name = r.str_ref().map_err(corrupt)?.to_owned();
  let usage = match r.u8().map_err(corrupt)? {
    0 => None,
    1 => Some(decode_reading(&mut r)?),
    _ => return Err(Error::Corrupt),
  };
  let user_cnt = r.bounded_len(MAX_MANIFEST_USER_CNT).map_err(corrupt)?;
  let need = user_cnt.checked_mul(8).ok_or(Error::Corrupt)?;
  if r.remaining() < need {
    return Err(Error::Corrupt);
  }
  let mut user_li = Vec::with_capacity(user_cnt);
  for _ in 0..user_cnt {
    user_li.push(r.u64().map_err(corrupt)?);
  }
  let source = r.u64().map_err(corrupt)?;
  let revision = r.u64().map_err(corrupt)?;
  drain_tlvs(&mut env)?;
  Ok(UsageManifest {
    name,
    usage,
    user_li,
    source,
    revision,
  })
}

/// Encodes one [`UsageDetail`] into a versioned binary envelope.
pub fn encode_usage_detail(detail: &UsageDetail) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  encode_reading(core, detail.usage);
  env.finish().map_err(corrupt)
}

/// Decodes one [`UsageDetail`] from a versioned binary envelope.
pub fn decode_usage_detail(raw: &[u8]) -> Result<UsageDetail> {
  let mut env = open_envelope(raw)?;
  let mut r = Reader::from_wire(*env.core());
  let usage = decode_reading(&mut r)?;
  drain_tlvs(&mut env)?;
  Ok(UsageDetail { usage })
}

/// Encodes one [`Bill`] into a versioned binary envelope.
pub fn encode_bill(bill: &Bill) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  encode_bill_status(core, bill.status);
  core.u64(bill.usage_as_of_ms);
  encode_version(core, bill.usage_version);
  core.u64(bill.settlement_version);
  core.opt_text(bill.currency.as_deref()).map_err(corrupt)?;
  encode_opt_decimal(core, bill.amount.as_ref())?;
  let detail_cnt = u32::try_from(bill.user_detail.len()).map_err(corrupt)?;
  core.u32(detail_cnt);
  for item in &bill.user_detail {
    core.u64(item.user);
    core.text(&item.currency).map_err(corrupt)?;
    encode_decimal(core, &item.amount)?;
  }
  encode_opt_money(core, bill.upstream.as_ref())?;
  encode_opt_money(core, bill.downstream.as_ref())?;
  env.finish().map_err(corrupt)
}

/// Decodes one [`Bill`] from a versioned binary envelope.
pub fn decode_bill(raw: &[u8]) -> Result<Bill> {
  let mut env = open_envelope(raw)?;
  let mut r = Reader::from_wire(*env.core());
  let status = decode_bill_status(&mut r)?;
  let usage_as_of_ms = r.u64().map_err(corrupt)?;
  let usage_version = decode_version(&mut r)?;
  let settlement_version = r.u64().map_err(corrupt)?;
  let currency = r.opt_str().map_err(corrupt)?.map(str::to_owned);
  let amount = decode_opt_decimal(&mut r)?;
  let detail_cnt = r.bounded_len(MAX_BILL_USER_CNT).map_err(corrupt)?;
  let min_need = detail_cnt.checked_mul(12).ok_or(Error::Corrupt)?;
  if r.remaining() < min_need {
    return Err(Error::Corrupt);
  }
  let mut user_detail = Vec::with_capacity(detail_cnt);
  for _ in 0..detail_cnt {
    user_detail.push(UserBill {
      user: r.u64().map_err(corrupt)?,
      currency: r.str_ref().map_err(corrupt)?.to_owned(),
      amount: decode_decimal(&mut r)?,
    });
  }
  let upstream = decode_opt_money(&mut r)?;
  let downstream = decode_opt_money(&mut r)?;
  drain_tlvs(&mut env)?;
  Ok(Bill {
    status,
    usage_as_of_ms,
    usage_version,
    settlement_version,
    currency,
    amount,
    user_detail,
    upstream,
    downstream,
  })
}

/// Encodes one [`Payment`] into a versioned binary envelope.
pub fn encode_payment(payment: &Payment) -> Result<Vec<u8>> {
  let mut env = EnvelopeWriter::new(CODEC_VERSION, 0);
  let core = env.core().map_err(corrupt)?;
  core.text(&payment.transaction).map_err(corrupt)?;
  core.text(&payment.currency).map_err(corrupt)?;
  encode_decimal(core, &payment.amount)?;
  env.finish().map_err(corrupt)
}

/// Decodes one [`Payment`] from a versioned binary envelope.
pub fn decode_payment(raw: &[u8]) -> Result<Payment> {
  let mut env = open_envelope(raw)?;
  let mut r = Reader::from_wire(*env.core());
  let transaction = r.str_ref().map_err(corrupt)?.to_owned();
  let currency = r.str_ref().map_err(corrupt)?.to_owned();
  let amount = decode_decimal(&mut r)?;
  drain_tlvs(&mut env)?;
  Ok(Payment {
    transaction,
    currency,
    amount,
  })
}
