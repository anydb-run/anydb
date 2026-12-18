//! Self-describing value codecs for org, allocation, role and ACL rows.
//!
//! Every value starts with a format byte and is length-delimited, so a
//! malformed value is rejected before any large allocation. The byte primitives
//! are the shared [`anydb_catalog::wire`] writer and reader; this module only
//! owns the org record layout. Credentials are encoded as a
//! [`CredentialKind`] tag plus length-prefixed verifier bytes; no plaintext
//! password form exists in the record model.

mod db;
mod identity;
mod org;

use anydb_base::{AuthCredential, CredentialKind};
use anydb_catalog::wire::{Reader, Writer};
pub(crate) use db::{
  decode_conn_lease, decode_db_resource, decode_db_retire, encode_conn_lease, encode_db_resource,
  encode_db_retire,
};
use hipstr::LocalHipStr;
pub(crate) use identity::{
  decode_acl, decode_acl_doc, decode_binding, decode_role, decode_role_member_flag, decode_user,
  encode_acl, encode_acl_doc, encode_binding, encode_role, encode_role_member_flag, encode_user,
};
pub(crate) use org::{
  decode_allocation, decode_destroy, decode_org, decode_org_row, encode_allocation, encode_destroy,
  encode_org, encode_org_row,
};

use crate::{
  error::{Error, Result},
  model::OrgRole,
};

/// Only value layout written by this crate.
const FORMAT: u8 = 1;
const ORG_FORMAT: u8 = 2;
const ROLE_FORMAT: u8 = 3;
const USER_FORMAT: u8 = 4;

/// Rejects a blank routing name or one containing the `role@org` separator.
fn validate_name(name: &str) -> Result<()> {
  if name.is_empty() || name.contains('@') {
    return Err(Error::CorruptValue);
  }
  Ok(())
}

/// Rejects a role name or connection limit that violates the persisted model.
fn validate_role(role: &OrgRole) -> Result<()> {
  validate_name(role.name.as_str())?;
  if role.conn_limit < -1 || role.user_id.is_some_and(|id| id.get() == 0) {
    return Err(Error::CorruptValue);
  }
  Ok(())
}

/// Appends one optional `u64`.
fn write_opt_u64(w: &mut Writer, value: Option<u64>) {
  match value {
    Some(raw) => {
      w.u8(1);
      w.u64(raw);
    }
    None => w.u8(0),
  }
}

/// Reads one optional `u64`.
fn read_opt_u64(r: &mut Reader<'_>) -> Result<Option<u64>> {
  match read_u8(r)? {
    0 => Ok(None),
    1 => Ok(Some(read_u64(r)?)),
    _ => Err(Error::CorruptValue),
  }
}

/// Appends one tagged credential.
fn encode_credential(w: &mut Writer, credential: &AuthCredential) -> Result<()> {
  w.u8(credential.kind().as_u8());
  match credential {
    AuthCredential::None => Ok(()),
    AuthCredential::ScramSha256(raw)
    | AuthCredential::CachingSha2(raw)
    | AuthCredential::OracleVerifier(raw) => write_raw(w, &raw[..]),
    AuthCredential::MysqlNative(raw) => write_raw(w, &raw[..]),
    AuthCredential::Ed25519(raw) | AuthCredential::ValkeySha256(raw) => write_raw(w, &raw[..]),
  }
}

/// Decodes one tagged credential.
fn decode_credential(r: &mut Reader<'_>) -> Result<AuthCredential> {
  let kind = CredentialKind::from_u8(read_u8(r)?).ok_or(Error::CorruptValue)?;
  Ok(match kind {
    CredentialKind::None => AuthCredential::None,
    CredentialKind::ScramSha256 => AuthCredential::ScramSha256(read_raw(r)?.to_vec()),
    CredentialKind::MysqlNative => AuthCredential::MysqlNative(read_fixed::<20>(r)?),
    CredentialKind::CachingSha2 => AuthCredential::CachingSha2(read_raw(r)?.to_vec()),
    CredentialKind::Ed25519 => AuthCredential::Ed25519(read_fixed::<32>(r)?),
    CredentialKind::OracleVerifier => AuthCredential::OracleVerifier(read_raw(r)?.to_vec()),
    CredentialKind::ValkeySha256 => AuthCredential::ValkeySha256(read_fixed::<32>(r)?),
  })
}

/// Reads one boolean byte.
fn read_bool(r: &mut Reader<'_>) -> Result<bool> {
  match read_u8(r)? {
    0 => Ok(false),
    1 => Ok(true),
    _ => Err(Error::CorruptValue),
  }
}

/// Reads one byte, mapping a truncated value to [`Error::CorruptValue`].
fn read_u8(r: &mut Reader<'_>) -> Result<u8> {
  r.u8().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `u32`.
fn read_u32(r: &mut Reader<'_>) -> Result<u32> {
  r.u32().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `i32`.
fn read_i32(r: &mut Reader<'_>) -> Result<i32> {
  r.i32().map_err(|_| Error::CorruptValue)
}

/// Reads one big-endian `u64`.
fn read_u64(r: &mut Reader<'_>) -> Result<u64> {
  r.u64().map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed byte string.
fn read_raw<'a>(r: &mut Reader<'a>) -> Result<&'a [u8]> {
  r.raw().map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed fixed-width credential payload.
fn read_fixed<const N: usize>(r: &mut Reader<'_>) -> Result<[u8; N]> {
  read_raw(r)?.try_into().map_err(|_| Error::CorruptValue)
}

/// Reads one fixed-width byte array.
fn read_array<const N: usize>(r: &mut Reader<'_>) -> Result<[u8; N]> {
  r.take(N)
    .map_err(|_| Error::CorruptValue)?
    .try_into()
    .map_err(|_| Error::CorruptValue)
}

/// Reads one length-prefixed UTF-8 string.
fn read_text(r: &mut Reader<'_>) -> Result<LocalHipStr<'static>> {
  r.text().map_err(|_| Error::CorruptValue)
}

/// Appends one length-prefixed byte string.
fn write_raw(w: &mut Writer, raw: &[u8]) -> Result<()> {
  w.raw(raw).map_err(|_| Error::CorruptValue)
}

/// Appends one length-prefixed UTF-8 string.
fn write_text(w: &mut Writer, text: &str) -> Result<()> {
  w.text(text).map_err(|_| Error::CorruptValue)
}

/// Rejects trailing bytes after the last field.
fn expect_end(r: &Reader<'_>) -> Result<()> {
  if r.is_empty() {
    Ok(())
  } else {
    Err(Error::CorruptValue)
  }
}
