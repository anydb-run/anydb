//! PostgreSQL `uuid-ossp` built-in extension.
//!
//! RFC 4122 v1 generation is stateless across cores: each worker thread owns a
//! `RefCell` map keyed by [`PluginScope`] holding per-org/database/generation
//! 100 ns timestamps, 14-bit clock sequences and random 48-bit nodes, so
//! concurrent orgs never share or observe each other's clock state. The
//! v1mc variant additionally sets the multicast and local-admin node bits.

use core::{cell::RefCell, marker::PhantomData, str::from_utf8};
use std::{
  borrow::Cow,
  collections::BTreeMap,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_plugin_core::{
  arity_err,
  crypto::{Md5, Sha1},
  datum_str, plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginScope, PluginSetBuf, PluginVolatility, ScalarPluginFnPtr,
};
use anydb_spi_type::{DatabaseId, Datum, OwnedDatum, SqlType, TenantId, UuidBytes};
use uuid::Uuid;

use crate::dispatch::{GenericScalarFnPtr, invoke_scalar_by_table, scalar_dispatch_ptr};

/// 100 ns intervals between the Gregorian epoch (1582-10-15) and the Unix epoch.
const GREGORIAN_OFFSET: u64 = 0x01B2_1DD2_1381_4000;
/// Node multicast bit (least significant bit of the first octet).
const NODE_MULTICAST: u8 = 0x01;
/// Node local-admin bit (second least significant bit of the first octet).
const NODE_LOCAL_ADMIN: u8 = 0x02;
/// Default cap on per-scope RFC 4122 v1 generator slots retained on one worker thread.
const DEFAULT_MAX_V1_SCOPE_CNT: usize = 512;

#[derive(Clone, Copy)]
struct V1State {
  last_ts: u64,
  clock_seq: u16,
  node: [u8; 6],
  last_used: u64,
}

struct V1StateStore {
  map: BTreeMap<PluginScope, V1State>,
  tick: u64,
  max_scope_cnt: usize,
}

impl V1StateStore {
  const fn new() -> Self {
    Self {
      map: BTreeMap::new(),
      tick: 0,
      max_scope_cnt: DEFAULT_MAX_V1_SCOPE_CNT,
    }
  }

  fn next_tick(&mut self) -> u64 {
    self.tick = self.tick.saturating_add(1);
    self.tick
  }

  fn evict_excess(&mut self, keep_scope: PluginScope) {
    if self.map.len() <= self.max_scope_cnt {
      return;
    }
    let excess = self.map.len().saturating_sub(self.max_scope_cnt);
    let mut cand_li: Vec<(u64, PluginScope)> = self
      .map
      .iter()
      .filter(|(scope, _)| **scope != keep_scope)
      .map(|(scope, state)| (state.last_used, *scope))
      .collect();
    cand_li.sort_by_key(|(seq, _)| *seq);
    for (_, scope) in cand_li.into_iter().take(excess) {
      self.map.remove(&scope);
    }
  }
}

thread_local! {
  static V1_STATE: RefCell<V1StateStore> = const { RefCell::new(V1StateStore::new()) };
}

/// Clears the cached RFC 4122 v1 clock state owned by `scope`.
pub fn clear_uuid_v1_scope(scope: PluginScope) {
  V1_STATE.with(|store| {
    store.borrow_mut().map.remove(&scope);
  });
}

/// Clears all cached RFC 4122 v1 clock states belonging to `(tenant_id, db_id)`.
pub fn clear_uuid_v1_db(tenant_id: TenantId, db_id: DatabaseId) {
  let target = PluginScope::new(tenant_id, db_id);
  V1_STATE.with(|store| {
    let mut store = store.borrow_mut();
    let drop_li: Vec<PluginScope> = store
      .map
      .keys()
      .copied()
      .filter(|scope| scope.same_db(target))
      .collect();
    for scope in drop_li {
      store.map.remove(&scope);
    }
  });
}

/// Number of scopes currently retaining RFC 4122 v1 clock state on this worker thread.
#[must_use]
pub fn uuid_v1_scope_cnt() -> usize {
  V1_STATE.with(|store| store.borrow().map.len())
}

/// Configures the maximum number of scopes retained in `V1_STATE` on this worker thread.
pub fn set_uuid_v1_max_scope_cnt(cap: usize) {
  V1_STATE.with(|store| {
    let mut store = store.borrow_mut();
    store.max_scope_cnt = cap.max(1);
    let keep = store.map.keys().next().copied().unwrap_or_default();
    store.evict_excess(keep);
  });
}

const UUID_OSSP_MANIFEST: PluginManifest = PluginManifest {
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

const UUID_OSSP_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("uuid_generate_v1", &[], SqlType::Uuid)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("uuid_generate_v1mc", &[], SqlType::Uuid)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "uuid_generate_v3",
    &[SqlType::AnyNonArray, SqlType::Text],
    SqlType::Uuid,
  ),
  SpiPluginFuncDef::static_scalar("uuid_generate_v4", &[], SqlType::Uuid)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "uuid_generate_v5",
    &[SqlType::AnyNonArray, SqlType::Text],
    SqlType::Uuid,
  ),
  SpiPluginFuncDef::static_scalar("uuid_nil", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_dns", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_url", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_oid", &[], SqlType::Uuid),
  SpiPluginFuncDef::static_scalar("uuid_ns_x500", &[], SqlType::Uuid),
];

struct UuidOsspTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> UuidOsspTable<H> {
  const PTR_LI: [GenericScalarFnPtr<H>; UUID_OSSP_FUNC_LI.len()] = [
    fn_uuid_v1::<H>,
    fn_uuid_v1mc::<H>,
    fn_uuid_v3::<H>,
    fn_uuid_v4::<H>,
    fn_uuid_v5::<H>,
    fn_uuid_nil::<H>,
    fn_uuid_ns_dns::<H>,
    fn_uuid_ns_url::<H>,
    fn_uuid_ns_oid::<H>,
    fn_uuid_ns_x500::<H>,
  ];
}

const UUID_OSSP_DYN_PTR_LI: [ScalarPluginFnPtr; UUID_OSSP_FUNC_LI.len()] = [
  |a, h| fn_uuid_v1(a, h),
  |a, h| fn_uuid_v1mc(a, h),
  |a, h| fn_uuid_v3(a, h),
  |a, h| fn_uuid_v4(a, h),
  |a, h| fn_uuid_v5(a, h),
  |a, h| fn_uuid_nil(a, h),
  |a, h| fn_uuid_ns_dns(a, h),
  |a, h| fn_uuid_ns_url(a, h),
  |a, h| fn_uuid_ns_oid(a, h),
  |a, h| fn_uuid_ns_x500(a, h),
];

/// Built-in PostgreSQL `uuid-ossp` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UuidOsspPlugin;

impl PgPlugin for UuidOsspPlugin {
  fn manifest(&self) -> &PluginManifest {
    &UUID_OSSP_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    UUID_OSSP_FUNC_LI
  }

  fn on_drop<H: PluginHost + ?Sized>(&mut self, host: &mut H) -> PluginResult<()> {
    clear_uuid_v1_scope(host.scope());
    Ok(())
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_ptr(&UUID_OSSP_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(
      UUID_OSSP_FUNC_LI,
      &UuidOsspTable::<H>::PTR_LI,
      name,
      arg_li,
      host,
    )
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

fn fill_random<const N: usize>() -> PluginResult<[u8; N]> {
  let mut buf = [0_u8; N];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

fn next_v1_state(scope: PluginScope) -> PluginResult<V1State> {
  V1_STATE.with(|store| {
    let mut store = store.borrow_mut();
    let tick = store.next_tick();
    let mut state = match store.map.get(&scope).copied() {
      Some(state) => state,
      None => {
        let mut node: [u8; 6] = fill_random()?;
        node[0] &= !(NODE_MULTICAST | NODE_LOCAL_ADMIN);
        let seq: [u8; 2] = fill_random()?;
        V1State {
          last_ts: 0,
          clock_seq: u16::from_le_bytes(seq) & 0x3fff,
          node,
          last_used: tick,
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
    state.last_used = tick;
    store.map.insert(scope, state);
    store.evict_excess(scope);
    Ok(state)
  })
}

fn now_100ns() -> u64 {
  // RFC 4122 v1 counts 100 ns intervals since the Gregorian epoch.
  let micro = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0_u64, |dur| {
      u64::try_from(dur.as_micros()).unwrap_or(u64::MAX)
    });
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

fn fn_uuid_v1<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v1", arg_li.len()));
  };
  let uuid = uuid_from_v1(next_v1_state(host.scope())?, false);
  Ok(OwnedDatum::Uuid(UuidBytes::new(*uuid.as_bytes())))
}

fn fn_uuid_v1mc<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v1mc", arg_li.len()));
  };
  let uuid = uuid_from_v1(next_v1_state(host.scope())?, true);
  Ok(OwnedDatum::Uuid(UuidBytes::new(*uuid.as_bytes())))
}

fn fn_uuid_v4<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("uuid_generate_v4", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(UuidBytes::new(*Uuid::new_v4().as_bytes())))
}

fn uuid_const(arg_li: &[Datum<'_>], name: &str, value: Uuid) -> PluginResult<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err(name, arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(UuidBytes::new(*value.as_bytes())))
}

fn fn_uuid_nil<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, "uuid_nil", Uuid::nil())
}

fn fn_uuid_ns_dns<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_dns", Uuid::NAMESPACE_DNS)
}

fn fn_uuid_ns_url<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_url", Uuid::NAMESPACE_URL)
}

fn fn_uuid_ns_oid<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_oid", Uuid::NAMESPACE_OID)
}

fn fn_uuid_ns_x500<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  uuid_const(arg_li, "uuid_ns_x500", Uuid::NAMESPACE_X500)
}

fn parse_namespace(datum: &Datum<'_>) -> PluginResult<Uuid> {
  match datum {
    Datum::Uuid(value) => Ok(Uuid::from_bytes(*value.as_bytes())),
    Datum::Text(text) => Uuid::parse_str(text)
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid namespace uuid")),
    Datum::Bytea(raw) => {
      let text = from_utf8(raw)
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

fn fn_uuid_v3<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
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
  Ok(OwnedDatum::Uuid(UuidBytes::new(byte_buf)))
}

fn fn_uuid_v5<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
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
  Ok(OwnedDatum::Uuid(UuidBytes::new(byte_buf)))
}
