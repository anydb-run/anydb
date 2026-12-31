//! PostgreSQL `uuid-ossp` built-in extension.
//!
//! RFC 4122 v1 generation keeps one clock state per [`PluginScope`] on the
//! worker thread: the 100 ns counter advances within a tick and the clock
//! sequence only re-rolls when the wall clock moves backwards, matching
//! e2fsprogs `uuid_generate_time`. Node ids are random multicast addresses,
//! so no host MAC address ever leaks into tenant data.

use core::cell::RefCell;
use std::{
  borrow::Cow,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_plugin_core::{Md5, Sha1, args, text, uuid};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginScope, PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId, UuidBytes};
use ihash::{HashMap, HashMapExt};
use uuid::Uuid;

use super::rng::random_array;

/// 100 ns intervals between the Gregorian epoch (1582-10-15) and the Unix epoch.
const GREGORIAN_OFFSET: u64 = 0x01B2_1DD2_1381_4000;
/// Node multicast bit (least significant bit of the first octet).
const NODE_MULTICAST: u8 = 0x01;
/// Node local-admin bit (second least significant bit of the first octet).
const NODE_LOCAL_ADMIN: u8 = 0x02;
/// Per-scope v1 clock states retained on one worker thread before a reset.
const MAX_V1_SCOPE_CNT: usize = 512;

/// Scope-local RFC 4122 v1 clock state.
#[derive(Clone, Copy)]
struct V1State {
  /// Last issued 100 ns timestamp.
  last_ts: u64,
  /// 14-bit clock sequence, re-rolled when the wall clock regresses.
  clock_seq: u16,
  /// 48-bit random node.
  node: [u8; 6],
}

thread_local! {
  static V1_STATE: RefCell<HashMap<PluginScope, V1State>> = RefCell::new(HashMap::new());
}

/// Clears the cached RFC 4122 v1 clock state owned by `scope`.
pub fn clear_uuid_v1_scope(scope: PluginScope) {
  V1_STATE.with(|state| state.borrow_mut().remove(&scope));
}

/// Clears every cached RFC 4122 v1 clock state of `(tenant_id, db_id)`.
pub fn clear_uuid_v1_db(tenant_id: TenantId, db_id: DatabaseId) {
  let target = PluginScope::new(tenant_id, db_id);
  V1_STATE.with(|state| state.borrow_mut().retain(|scope, _| !scope.same_db(target)));
}

/// 100 ns intervals since the Gregorian epoch.
fn now_100ns() -> u64 {
  let micros = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |duration| duration.as_micros()) as u64;
  micros.saturating_mul(10).saturating_add(GREGORIAN_OFFSET)
}

/// Draws a fresh 14-bit clock sequence and a unicast random node.
fn random_v1_identity() -> PluginResult<V1State> {
  let seq = random_array::<2>()?;
  let mut node = random_array::<6>()?;
  node[0] &= !(NODE_MULTICAST | NODE_LOCAL_ADMIN);
  Ok(V1State {
    last_ts: 0,
    clock_seq: u16::from_be_bytes(seq) & 0x3fff,
    node,
  })
}

/// Advances the v1 clock of `scope` and returns the state to encode.
fn next_v1_state(scope: PluginScope) -> PluginResult<V1State> {
  V1_STATE.with(|state| {
    let mut state = state.borrow_mut();
    let now = now_100ns();
    let Some(current) = state.get_mut(&scope) else {
      if state.len() >= MAX_V1_SCOPE_CNT {
        // Evict the least recently issued scope instead of global jitter.
        let oldest = state
          .iter()
          .min_by_key(|(_, current)| current.last_ts)
          .map(|(scope, _)| *scope);
        if let Some(oldest) = oldest {
          state.remove(&oldest);
        }
      }
      let init = V1State {
        last_ts: now,
        ..random_v1_identity()?
      };
      state.insert(scope, init);
      return Ok(init);
    };
    if now > current.last_ts {
      current.last_ts = now;
    } else if now < current.last_ts {
      // Wall clock regression: keep counting and re-roll the sequence.
      let seq = random_array::<2>()?;
      current.clock_seq = u16::from_be_bytes(seq) & 0x3fff;
      current.last_ts = current.last_ts.saturating_add(1);
    } else {
      current.last_ts = now.saturating_add(1);
    }
    Ok(*current)
  })
}

/// Encodes `state` as an RFC 4122 v1 UUID.
fn uuid_v1(state: V1State, multicast: bool) -> UuidBytes {
  let ts = state.last_ts;
  let mut out = [0_u8; 16];
  out[..4].copy_from_slice(&(ts as u32).to_be_bytes());
  out[4..6].copy_from_slice(&((ts >> 32) as u16).to_be_bytes());
  out[6..8].copy_from_slice(&(((ts >> 48) as u16 & 0x0fff) | 0x1000).to_be_bytes());
  out[8] = ((state.clock_seq >> 8) as u8) | 0x80;
  out[9] = state.clock_seq as u8;
  out[10..].copy_from_slice(&state.node);
  out[10] |= NODE_MULTICAST;
  if multicast {
    out[10] |= NODE_LOCAL_ADMIN;
  }
  UuidBytes::new(out)
}

/// Streaming hash used for name-based UUIDs.
trait NameHash: Sized {
  /// Starts an empty hash.
  fn new() -> Self;
  /// Absorbs `data`.
  fn update(&mut self, data: &[u8]);
  /// Finishes and truncates to the 16 UUID bytes.
  fn finalize_16(self) -> [u8; 16];
}

impl NameHash for Md5 {
  fn new() -> Self {
    Md5::new()
  }

  fn update(&mut self, data: &[u8]) {
    Md5::update(self, data);
  }

  fn finalize_16(self) -> [u8; 16] {
    Md5::finalize(self)
  }
}

impl NameHash for Sha1 {
  fn new() -> Self {
    Sha1::new()
  }

  fn update(&mut self, data: &[u8]) {
    Sha1::update(self, data);
  }

  fn finalize_16(self) -> [u8; 16] {
    let digest = Sha1::finalize(self);
    let mut head = [0_u8; 16];
    head.copy_from_slice(&digest[..16]);
    head
  }
}

/// RFC 4122 §4.3 name-based UUID: hash `namespace || name`, then stamp the
/// version and variant bits.
fn uuid_name_based<H: NameHash>(namespace: UuidBytes, name: &str, version: u8) -> UuidBytes {
  let mut hasher = H::new();
  hasher.update(namespace.as_bytes());
  hasher.update(name.as_bytes());
  let mut out = hasher.finalize_16();
  out[6] = (out[6] & 0x0f) | version;
  out[8] = (out[8] & 0x3f) | 0x80;
  UuidBytes::new(out)
}

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("uuid-ossp"),
  default_version: Cow::Borrowed("1.1"),
  comment: Cow::Borrowed("generate universally unique identifiers (UUIDs)"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("uuid_ossp"),
};

const fn volatile_uuid(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[], SqlType::Uuid)
    .with_volatility(PluginVolatility::Volatile)
}

const fn named_uuid(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Uuid, SqlType::Text], SqlType::Uuid)
}

const FUNC_LI: &[SpiPluginFuncDef] = &[
  volatile_uuid("uuid_generate_v1"),
  volatile_uuid("uuid_generate_v1mc"),
  named_uuid("uuid_generate_v3"),
  volatile_uuid("uuid_generate_v4"),
  named_uuid("uuid_generate_v5"),
  SpiPluginFuncDef::static_scalar("uuid_nil", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_dns", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_url", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_oid", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_x500", &[], SqlType::Uuid),
];

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Host(fn_uuid_v1),
  PluginScalarDispatch::Host(fn_uuid_v1mc),
  PluginScalarDispatch::Ptr(fn_uuid_v3),
  PluginScalarDispatch::Ptr(fn_uuid_v4),
  PluginScalarDispatch::Ptr(fn_uuid_v5),
  PluginScalarDispatch::Ptr(fn_uuid_nil),
  PluginScalarDispatch::Ptr(fn_uuid_ns_dns),
  PluginScalarDispatch::Ptr(fn_uuid_ns_url),
  PluginScalarDispatch::Ptr(fn_uuid_ns_oid),
  PluginScalarDispatch::Ptr(fn_uuid_ns_x500),
];

/// Built-in PostgreSQL `uuid-ossp` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UuidOsspPlugin;

impl PgPlugin for UuidOsspPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn on_drop<H: PluginHost + ?Sized>(&mut self, host: &mut H) -> PluginResult<()> {
    clear_uuid_v1_scope(host.scope());
    Ok(())
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    DISPATCH_LI.get(func_idx).copied()
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}

fn fn_uuid_v1(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  args::<0>(arg_li)?;
  Ok(OwnedDatum::Uuid(uuid_v1(
    next_v1_state(host.scope())?,
    false,
  )))
}

fn fn_uuid_v1mc(arg_li: &[Datum<'_>], host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  args::<0>(arg_li)?;
  Ok(OwnedDatum::Uuid(uuid_v1(
    next_v1_state(host.scope())?,
    true,
  )))
}

fn fn_uuid_v4(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  args::<0>(arg_li)?;
  Ok(OwnedDatum::Uuid(UuidBytes::new(*Uuid::new_v4().as_bytes())))
}

fn fn_uuid_v3(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [namespace, name] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Uuid(uuid_name_based::<Md5>(
    uuid(namespace)?,
    text(name)?,
    0x30,
  )))
}

fn fn_uuid_v5(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [namespace, name] = args::<2>(arg_li)?;
  Ok(OwnedDatum::Uuid(uuid_name_based::<Sha1>(
    uuid(namespace)?,
    text(name)?,
    0x50,
  )))
}

fn uuid_const(arg_li: &[Datum<'_>], value: UuidBytes) -> PluginResult<OwnedDatum> {
  args::<0>(arg_li)?;
  Ok(OwnedDatum::Uuid(value))
}

fn fn_uuid_nil(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, UuidBytes::default())
}

fn fn_uuid_ns_dns(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, UuidBytes::new(*Uuid::NAMESPACE_DNS.as_bytes()))
}

fn fn_uuid_ns_url(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, UuidBytes::new(*Uuid::NAMESPACE_URL.as_bytes()))
}

fn fn_uuid_ns_oid(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, UuidBytes::new(*Uuid::NAMESPACE_OID.as_bytes()))
}

fn fn_uuid_ns_x500(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, UuidBytes::new(*Uuid::NAMESPACE_X500.as_bytes()))
}
