//! PostgreSQL `uuid-ossp` built-in extension.
//!
//! RFC 4122 v1 generation is stateless across cores: each worker thread owns a
//! `Cell` holding the last 100 ns timestamp, the 14-bit clock sequence and a
//! random 48-bit node, so no lock or cross-core coordination is needed. The
//! v1mc variant additionally sets the multicast and local-admin node bits.

use core::{cell::Cell, str::from_utf8};

use anydb_base::{
  OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType,
  crypto::{Md5, Sha1},
  now_us,
};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginSpec, PluginVolatility, Result,
  arity_err, datum_str, plugin_err,
};
use uuid::Uuid;

/// 100 ns intervals between the Gregorian epoch (1582-10-15) and the Unix epoch.
const GREGORIAN_OFFSET: u64 = 0x01B2_1DD2_1381_4000;
/// Node multicast bit (least significant bit of the first octet).
const NODE_MULTICAST: u8 = 0x01;
/// Node local-admin bit (second least significant bit of the first octet).
const NODE_LOCAL_ADMIN: u8 = 0x02;

#[derive(Clone, Copy)]
struct V1State {
  last_ts: u64,
  clock_seq: u16,
  node: [u8; 6],
}

thread_local! {
  static V1_STATE: Cell<Option<V1State>> = const { Cell::new(None) };
}

/// Built-in PostgreSQL `uuid-ossp` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UuidOsspPlugin;

impl PgPlugin for UuidOsspPlugin {
  fn spec(&self) -> PluginSpec {
    let manifest = PluginManifest {
      name: String::from("uuid-ossp"),
      default_version: String::from("1.1"),
      comment: String::from("generate universally unique identifiers (UUIDs)"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("uuid_ossp"),
    };
    PluginSpec::new(manifest).with_func_li({
      const LI: &[PluginFuncDef] = &[
        PluginFuncDef::static_scalar("uuid_generate_v1", &[], SqlType::Uuid, fn_uuid_v1)
          .with_volatility(PluginVolatility::Volatile),
        PluginFuncDef::static_scalar("uuid_generate_v1mc", &[], SqlType::Uuid, fn_uuid_v1mc)
          .with_volatility(PluginVolatility::Volatile),
        PluginFuncDef::static_scalar(
          "uuid_generate_v3",
          &[SqlType::AnyNonArray, SqlType::Text],
          SqlType::Uuid,
          fn_uuid_v3,
        ),
        PluginFuncDef::static_scalar("uuid_generate_v4", &[], SqlType::Uuid, fn_uuid_v4)
          .with_volatility(PluginVolatility::Volatile),
        PluginFuncDef::static_scalar(
          "uuid_generate_v5",
          &[SqlType::AnyNonArray, SqlType::Text],
          SqlType::Uuid,
          fn_uuid_v5,
        ),
        PluginFuncDef::static_scalar("uuid_nil", &[], SqlType::Uuid, fn_uuid_nil),
        PluginFuncDef::static_scalar("uuid_ns_dns", &[], SqlType::Uuid, fn_uuid_ns_dns),
        PluginFuncDef::static_scalar("uuid_ns_url", &[], SqlType::Uuid, fn_uuid_ns_url),
        PluginFuncDef::static_scalar("uuid_ns_oid", &[], SqlType::Uuid, fn_uuid_ns_oid),
        PluginFuncDef::static_scalar("uuid_ns_x500", &[], SqlType::Uuid, fn_uuid_ns_x500),
      ];
      LI.to_vec()
    })
  }
}

fn fill_random<const N: usize>() -> Result<[u8; N]> {
  let mut buf = [0_u8; N];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

fn next_v1_state() -> Result<V1State> {
  V1_STATE.with(|slot| {
    let mut state = match slot.get() {
      Some(state) => state,
      None => {
        let mut node: [u8; 6] = fill_random()?;
        node[0] &= !(NODE_MULTICAST | NODE_LOCAL_ADMIN);
        let seq: [u8; 2] = fill_random()?;
        V1State {
          last_ts: 0,
          clock_seq: u16::from_le_bytes(seq) & 0x3fff,
          node,
        }
      }
    };
    let now = now_100ns();
    if now > state.last_ts {
      state.last_ts = now;
    } else {
      state.last_ts = state.last_ts.wrapping_add(1);
      state.clock_seq = state.clock_seq.wrapping_add(1) & 0x3fff;
    }
    slot.set(Some(state));
    Ok(state)
  })
}

fn now_100ns() -> u64 {
  // The executor's cached wall clock counts microseconds; RFC 4122 v1 needs
  // 100 ns intervals since the Gregorian epoch.
  let micro = u64::try_from(now_us()).unwrap_or(0);
  micro.saturating_mul(10).saturating_add(GREGORIAN_OFFSET)
}

fn uuid_from_v1(state: V1State, multicast: bool) -> Uuid {
  let ts = state.last_ts;
  let time_low = (ts & 0xffff_ffff) as u32;
  let time_mid = ((ts >> 32) & 0xffff) as u16;
  let time_hi = ((ts >> 48) & 0x0fff) as u16 | 0x1000;
  let clock_seq = state.clock_seq & 0x3fff;
  let mut node = state.node;
  node[0] |= NODE_MULTICAST;
  if multicast {
    node[0] |= NODE_LOCAL_ADMIN;
  }
  let mut byte_buf = [0_u8; 16];
  byte_buf[..4].copy_from_slice(&time_low.to_be_bytes());
  byte_buf[4..6].copy_from_slice(&time_mid.to_be_bytes());
  byte_buf[6..8].copy_from_slice(&time_hi.to_be_bytes());
  byte_buf[8] = ((clock_seq >> 8) as u8) | 0x80;
  byte_buf[9] = clock_seq as u8;
  byte_buf[10..].copy_from_slice(&node);
  Uuid::from_bytes(byte_buf)
}

fn fn_uuid_v1(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v1", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(uuid_from_v1(next_v1_state()?, false)))
}

fn fn_uuid_v1mc(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v1mc", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(uuid_from_v1(next_v1_state()?, true)))
}

fn fn_uuid_v4(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v4", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(Uuid::new_v4()))
}

fn uuid_const(arg_li: &[OwnedDatum], name: &str, value: Uuid) -> Result<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(value))
}

fn fn_uuid_nil(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  uuid_const(arg_li, "uuid_nil", Uuid::nil())
}

fn fn_uuid_ns_dns(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_dns", Uuid::NAMESPACE_DNS)
}

fn fn_uuid_ns_url(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_url", Uuid::NAMESPACE_URL)
}

fn fn_uuid_ns_oid(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_oid", Uuid::NAMESPACE_OID)
}

fn fn_uuid_ns_x500(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_x500", Uuid::NAMESPACE_X500)
}

fn parse_namespace(datum: &OwnedDatum) -> Result<Uuid> {
  match datum {
    OwnedDatum::Uuid(value) => Ok(*value),
    OwnedDatum::Text(text) => Uuid::parse_str(text.as_str())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid namespace uuid")),
    OwnedDatum::Bytea(raw) => {
      let text = from_utf8(raw.as_slice())
        .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid namespace uuid"))?;
      Uuid::parse_str(text)
        .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid namespace uuid"))
    }
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "uuid_generate_v3/v5 expects a uuid namespace",
    )),
  }
}

fn fn_uuid_v3(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [namespace, name] = arg_li else {
    return Err(arity_err("uuid_generate_v3", arg_li.len()));
  };
  let namespace = parse_namespace(namespace)?;
  let name = datum_str(name)?;
  let mut hasher = Md5::new();
  hasher.update(namespace.as_bytes());
  hasher.update(name.as_bytes());
  let digest = hasher.finalize();
  let mut byte_buf = [0_u8; 16];
  byte_buf.copy_from_slice(&digest[..16]);
  byte_buf[6] = (byte_buf[6] & 0x0f) | 0x30;
  byte_buf[8] = (byte_buf[8] & 0x3f) | 0x80;
  Ok(OwnedDatum::Uuid(Uuid::from_bytes(byte_buf)))
}

fn fn_uuid_v5(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [namespace, name] = arg_li else {
    return Err(arity_err("uuid_generate_v5", arg_li.len()));
  };
  let namespace = parse_namespace(namespace)?;
  let name = datum_str(name)?;
  let mut hasher = Sha1::new();
  hasher.update(namespace.as_bytes());
  hasher.update(name.as_bytes());
  let digest = hasher.finalize();
  let mut byte_buf = [0_u8; 16];
  byte_buf.copy_from_slice(&digest[..16]);
  byte_buf[6] = (byte_buf[6] & 0x0f) | 0x50;
  byte_buf[8] = (byte_buf[8] & 0x3f) | 0x80;
  Ok(OwnedDatum::Uuid(Uuid::from_bytes(byte_buf)))
}
