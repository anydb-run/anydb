//! Fixed-width binary hash types (`hash16`, `hash32`) registered by `anydb_pgext`.

use core::str::from_utf8;

use anydb_hash::{Hash16, Hash32};
use anydb_plugin_core::{
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE,
  SQLSTATE_INVALID_TEXT_REPRESENTATION, args, cmp_ord, plugin_err, text,
};
use anydb_spi_plugin::{
  PluginFuncDef as SpiPluginFuncDef, PluginOpDef, PluginResult, PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType, UuidBytes};
use ihash::seed;

use super::{CMP_LIST, PgextDispatch, binary_op, op::CmpOp, owned_scalar, type_def};

/// One fixed-width binary hash type handled by `anydb_pgext`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum HashKind {
  /// 16-byte fixed-width binary hash (`hash16`).
  H16 = 0,
  /// 32-byte fixed-width binary hash (`hash32`).
  H32 = 1,
}

const HASH_KIND_LI: [HashKind; 2] = [HashKind::H16, HashKind::H32];

impl HashKind {
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::H16,
      1 => Self::H32,
      _ => return None,
    })
  }

  pub(crate) const fn name(self) -> &'static str {
    match self {
      Self::H16 => "hash16",
      Self::H32 => "hash32",
    }
  }

  pub(crate) const fn sql_type(self) -> SqlType {
    match self {
      Self::H16 => SqlType::Hash16,
      Self::H32 => SqlType::Hash32,
    }
  }

  pub(crate) const fn byte_len(self) -> i32 {
    match self {
      Self::H16 => 16,
      Self::H32 => 32,
    }
  }
}

/// Dispatch action for `hash16` and `hash32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum HashAction {
  In = 0,
  Out = 1,
  Smaller = 2,
  Larger = 3,
  Hash = 4,
  HashExt = 5,
  OctetLen = 6,
  FromBytea = 7,
  ToBytea = 8,
  FromUuid = 9,
  ToUuid = 10,
  Compare = 11,
}

impl HashAction {
  pub(crate) const fn from_u8(raw: u8) -> Option<Self> {
    Some(match raw {
      0 => Self::In,
      1 => Self::Out,
      2 => Self::Smaller,
      3 => Self::Larger,
      4 => Self::Hash,
      5 => Self::HashExt,
      6 => Self::OctetLen,
      7 => Self::FromBytea,
      8 => Self::ToBytea,
      9 => Self::FromUuid,
      10 => Self::ToUuid,
      11 => Self::Compare,
      _ => return None,
    })
  }
}

pub(crate) fn push_hash_types(type_li: &mut Vec<PluginTypeDef>) {
  for kind in HASH_KIND_LI {
    type_li.push(type_def(kind.name(), kind.sql_type()));
  }
}

pub(crate) fn push_hash_support(
  func_li: &mut Vec<SpiPluginFuncDef>,
  dispatch_li: &mut Vec<PgextDispatch>,
  op_li: &mut Vec<PluginOpDef>,
) {
  let mut register =
    |name: String, arg_ty_li: Vec<SqlType>, ret_ty: SqlType, entry: PgextDispatch| {
      func_li.push(owned_scalar(name, arg_ty_li, ret_ty));
      dispatch_li.push(entry);
    };

  for kind in HASH_KIND_LI {
    let name = kind.name();
    let ty = kind.sql_type();
    register(
      format!("{name}_in"),
      vec![SqlType::Text],
      ty,
      PgextDispatch::HashOp(kind, HashAction::In, CmpOp::Cmp),
    );
    register(
      format!("{name}_out"),
      vec![ty],
      SqlType::Text,
      PgextDispatch::HashOp(kind, HashAction::Out, CmpOp::Cmp),
    );
    register(
      format!("{name}_smaller"),
      vec![ty, ty],
      ty,
      PgextDispatch::HashOp(kind, HashAction::Smaller, CmpOp::Cmp),
    );
    register(
      format!("{name}_larger"),
      vec![ty, ty],
      ty,
      PgextDispatch::HashOp(kind, HashAction::Larger, CmpOp::Cmp),
    );
    register(
      format!("{name}_hash"),
      vec![ty],
      SqlType::Int4,
      PgextDispatch::HashOp(kind, HashAction::Hash, CmpOp::Cmp),
    );
    register(
      format!("{name}_hash_extended"),
      vec![ty, SqlType::Int8],
      SqlType::Int8,
      PgextDispatch::HashOp(kind, HashAction::HashExt, CmpOp::Cmp),
    );
    register(
      format!("{name}_octet_length"),
      vec![ty],
      SqlType::Int4,
      PgextDispatch::HashOp(kind, HashAction::OctetLen, CmpOp::Cmp),
    );
    register(
      format!("{name}_length"),
      vec![ty],
      SqlType::Int4,
      PgextDispatch::HashOp(kind, HashAction::OctetLen, CmpOp::Cmp),
    );
    register(
      format!("bytea_to_{name}"),
      vec![SqlType::Bytea],
      ty,
      PgextDispatch::HashOp(kind, HashAction::FromBytea, CmpOp::Cmp),
    );
    register(
      format!("{name}_to_bytea"),
      vec![ty],
      SqlType::Bytea,
      PgextDispatch::HashOp(kind, HashAction::ToBytea, CmpOp::Cmp),
    );
    register(
      format!("{name}_cmp"),
      vec![ty, ty],
      SqlType::Int4,
      PgextDispatch::HashOp(kind, HashAction::Compare, CmpOp::Cmp),
    );

    if kind == HashKind::H16 {
      register(
        String::from("uuid_to_hash16"),
        vec![SqlType::Uuid],
        SqlType::Hash16,
        PgextDispatch::HashOp(kind, HashAction::FromUuid, CmpOp::Cmp),
      );
      register(
        String::from("hash16_to_uuid"),
        vec![SqlType::Hash16],
        SqlType::Uuid,
        PgextDispatch::HashOp(kind, HashAction::ToUuid, CmpOp::Cmp),
      );
    }

    for (symbol, suffix, cmp_op) in CMP_LIST {
      let fn_name = format!("{name}_{suffix}");
      let entry = PgextDispatch::HashOp(kind, HashAction::Compare, cmp_op);
      register(fn_name.clone(), vec![ty, ty], SqlType::Bool, entry);
      op_li.push(binary_op(symbol, Some(ty), ty, SqlType::Bool, fn_name));
    }
  }
}

fn bad_hash_type(kind: HashKind, value: &Datum<'_>) -> anydb_spi_plugin::PluginErr {
  plugin_err(
    SQLSTATE_DATATYPE_MISMATCH,
    format!(
      "expected {} argument, got {:?}",
      kind.name(),
      value.sql_type()
    ),
  )
}

fn bad_seed_type(value: &Datum<'_>) -> anydb_spi_plugin::PluginErr {
  plugin_err(
    SQLSTATE_DATATYPE_MISMATCH,
    format!("expected bigint seed argument, got {:?}", value.sql_type()),
  )
}

fn hash_bytes<'a>(kind: HashKind, value: &'a Datum<'a>) -> PluginResult<&'a [u8]> {
  match (kind, value) {
    (HashKind::H16, Datum::Hash16(h)) => Ok(h.as_slice()),
    (HashKind::H32, Datum::Hash32(h)) => Ok(*h),
    _ => Err(bad_hash_type(kind, value)),
  }
}

fn owned_from_bytes(kind: HashKind, raw: &[u8]) -> PluginResult<OwnedDatum> {
  match kind {
    HashKind::H16 => Hash16::from_slice(raw)
      .map(OwnedDatum::Hash16)
      .map_err(|_| {
        plugin_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "invalid byte length for type hash16: expected 16, got {}",
            raw.len()
          ),
        )
      }),
    HashKind::H32 => Hash32::from_slice(raw)
      .map(|h| OwnedDatum::Hash32(Box::new(h)))
      .map_err(|_| {
        plugin_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!(
            "invalid byte length for type hash32: expected 32, got {}",
            raw.len()
          ),
        )
      }),
  }
}

fn format_hash(kind: HashKind, value: &Datum<'_>) -> PluginResult<String> {
  let raw = hash_bytes(kind, value)?;
  match kind {
    HashKind::H16 => {
      let h = Hash16::from_slice(raw).map_err(|_| bad_hash_type(kind, value))?;
      let mut buf = [0_u8; Hash16::PG_TEXT_LEN];
      let len = h.write_pg_hex_buf(&mut buf);
      hex_text(&buf[..len])
    }
    HashKind::H32 => {
      let h = Hash32::from_slice(raw).map_err(|_| bad_hash_type(kind, value))?;
      let mut buf = [0_u8; Hash32::PG_TEXT_LEN];
      let len = h.write_pg_hex_buf(&mut buf);
      hex_text(&buf[..len])
    }
  }
}

/// Converts the ASCII hex bytes produced by `write_pg_hex_buf` into text.
fn hex_text(raw: &[u8]) -> PluginResult<String> {
  from_utf8(raw)
    .map(str::to_owned)
    .map_err(|_| plugin_err(SQLSTATE_INTERNAL_ERROR, "hash hex output is not ASCII"))
}

fn parse_hash(kind: HashKind, text: &str) -> PluginResult<OwnedDatum> {
  let err = || {
    plugin_err(
      SQLSTATE_INVALID_TEXT_REPRESENTATION,
      format!("invalid input syntax for type {}: \"{text}\"", kind.name()),
    )
  };
  match kind {
    HashKind::H16 => Hash16::parse_text(text)
      .map(OwnedDatum::Hash16)
      .map_err(|_| err()),
    HashKind::H32 => Hash32::parse_text(text)
      .map(|h| OwnedDatum::Hash32(Box::new(h)))
      .map_err(|_| err()),
  }
}

pub(crate) fn dispatch_hash(
  kind: HashKind,
  action: HashAction,
  cmp_op: CmpOp,
  arg_li: &[Datum<'_>],
) -> PluginResult<OwnedDatum> {
  match action {
    HashAction::In => {
      let [value] = args::<1>(arg_li)?;
      parse_hash(kind, text(value)?)
    }
    HashAction::Out => {
      let [value] = args::<1>(arg_li)?;
      Ok(OwnedDatum::Text(format_hash(kind, value)?.into()))
    }
    HashAction::Smaller => {
      let [left, right] = args::<2>(arg_li)?;
      let l = hash_bytes(kind, left)?;
      let r = hash_bytes(kind, right)?;
      owned_from_bytes(kind, if l < r { l } else { r })
    }
    HashAction::Larger => {
      let [left, right] = args::<2>(arg_li)?;
      let l = hash_bytes(kind, left)?;
      let r = hash_bytes(kind, right)?;
      owned_from_bytes(kind, if l > r { l } else { r })
    }
    HashAction::Hash => {
      let [value] = args::<1>(arg_li)?;
      let raw = hash_bytes(kind, value)?;
      Ok(OwnedDatum::Int4(ihash::hash64(raw) as i32))
    }
    HashAction::HashExt => {
      let [value, seed] = args::<2>(arg_li)?;
      let raw = hash_bytes(kind, value)?;
      let Datum::Int8(seed_val) = *seed else {
        return Err(bad_seed_type(seed));
      };
      Ok(OwnedDatum::Int8(seed::hash64(raw, seed_val as u64) as i64))
    }
    HashAction::OctetLen => {
      let [value] = args::<1>(arg_li)?;
      let _ = hash_bytes(kind, value)?;
      Ok(OwnedDatum::Int4(kind.byte_len()))
    }
    HashAction::FromBytea => {
      let [value] = args::<1>(arg_li)?;
      let Datum::Bytea(raw) = *value else {
        return Err(bad_hash_type(kind, value));
      };
      owned_from_bytes(kind, raw)
    }
    HashAction::ToBytea => {
      let [value] = args::<1>(arg_li)?;
      Ok(OwnedDatum::Bytea(hash_bytes(kind, value)?.into()))
    }
    HashAction::FromUuid => {
      let [value] = args::<1>(arg_li)?;
      let Datum::Uuid(uuid) = *value else {
        return Err(bad_hash_type(kind, value));
      };
      Ok(OwnedDatum::Hash16(Hash16::new(*uuid.as_bytes())))
    }
    HashAction::ToUuid => {
      let [value] = args::<1>(arg_li)?;
      let raw = hash_bytes(HashKind::H16, value)?;
      let field: [u8; 16] = raw.try_into().map_err(|_| bad_hash_type(kind, value))?;
      Ok(OwnedDatum::Uuid(UuidBytes::new(field)))
    }
    HashAction::Compare => {
      let [left, right] = args::<2>(arg_li)?;
      let l = hash_bytes(kind, left)?;
      let r = hash_bytes(kind, right)?;
      let ord = l.cmp(r);
      Ok(match cmp_op {
        CmpOp::Lt => OwnedDatum::Bool(ord.is_lt()),
        CmpOp::Le => OwnedDatum::Bool(ord.is_le()),
        CmpOp::Eq => OwnedDatum::Bool(ord.is_eq()),
        CmpOp::Ne => OwnedDatum::Bool(ord.is_ne()),
        CmpOp::Ge => OwnedDatum::Bool(ord.is_ge()),
        CmpOp::Gt => OwnedDatum::Bool(ord.is_gt()),
        CmpOp::Cmp => OwnedDatum::Int4(cmp_ord(ord)),
      })
    }
  }
}
