//! Integration tests for the feature-gated `pgcrypto` and `uuid-ossp` plugins.

#![cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]

#[cfg(feature = "pgcrypto")]
#[path = "crypto/cipher.rs"]
mod cipher;
#[cfg(feature = "pgcrypto")]
#[path = "crypto/crypt.rs"]
mod crypt;
#[cfg(feature = "pgcrypto")]
#[path = "crypto/hash.rs"]
mod hash;
#[cfg(feature = "pgcrypto")]
#[path = "crypto/pgp.rs"]
mod pgp;
#[cfg(feature = "uuid_ossp")]
#[path = "crypto/uuid.rs"]
mod uuid;

#[cfg(feature = "pgcrypto")]
use anydb_plugin_core::err_sqlstate;
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, SqlArrayRef};
use anydb_spi_plugin::{PgPlugin, PluginResult};
use anydb_spi_type::{OwnedDatum, SqlType};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

fn registry<P: PgPlugin + 'static>(plugin: P, name: &str) -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(plugin);
  registry
    .install_builtin(name, None, None, false, false)
    .unwrap();
  registry
}

fn eval(
  registry: &PluginRegistry,
  name: &str,
  arg_li: &[OwnedDatum],
  host: &mut LocalPluginCallCtx<'_>,
) -> PluginResult<OwnedDatum> {
  // The binder casts arguments to the declared signature, so pick the
  // overload by exact argument types.
  let ty_li: Vec<SqlType> = arg_li
    .iter()
    .map(|datum| match datum {
      OwnedDatum::Array(array) => {
        let view = SqlArrayRef::from_ref(array.as_view()).expect("well-formed array");
        view.elem_type().array_of()
      }
      _ => datum.sql_type().expect("typed argument"),
    })
    .collect();
  let def = registry
    .resolve_func_typed(name, &ty_li)
    .expect("function is registered for these argument types");
  assert_eq!(def.arg_ty_li.as_ref(), ty_li.as_slice(), "exact overload");
  def.invoke_scalar(&borrow_args(arg_li), host)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[cfg(feature = "pgcrypto")]
fn assert_err(result: PluginResult<OwnedDatum>, sqlstate: &str, message: &str) {
  let err = result.expect_err("expected failure");
  assert_eq!(err_sqlstate(&err), sqlstate);
  assert!(
    format!("{err}").contains(message),
    "unexpected error message: {err}"
  );
}

#[cfg(feature = "pgcrypto")]
fn raw(value: &[u8]) -> OwnedDatum {
  OwnedDatum::Bytea(value.to_vec().into())
}

#[cfg(feature = "pgcrypto")]
fn as_raw(datum: OwnedDatum) -> Vec<u8> {
  match datum {
    OwnedDatum::Bytea(value) => value.to_vec(),
    other => panic!("expected bytea, got {other:?}"),
  }
}

#[cfg(feature = "pgcrypto")]
fn hex(value: &[u8]) -> String {
  let mut out = String::with_capacity(value.len() * 2);
  for byte in value {
    out.push(char::from_digit(u32::from(byte >> 4), 16).unwrap());
    out.push(char::from_digit(u32::from(byte & 0x0f), 16).unwrap());
  }
  out
}
