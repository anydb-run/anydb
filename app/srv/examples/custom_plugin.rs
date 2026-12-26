//! Example custom Rust `PgPlugin` wired in `main.rs` via `ServerApp` ("Rust-as-config").
//!
//! `ServerApp::new()` already composes every Cargo-feature-enabled built-in extension,
//! so the binary only adds its own plugins on top of the standard set.

use std::{cell::Cell, process::ExitCode, rc::Rc};

use anydb_spi_plugin::{
  PgPlugin, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};
use anydb_srv::app::{PgModule, ServerApp};

/// Stateless extension preinstalled on every worker core.
#[derive(Clone, Default)]
struct HelloPlugin;

impl PgPlugin for HelloPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("hello_ext", "1.0", "Custom Rust plugin example");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] = &[SpiPluginFuncDef::static_scalar(
      "hello_ext",
      &[SqlType::Text],
      SqlType::Text,
    )];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name == "hello_ext" {
      return greet(arg_li, host);
    }
    Ok(OwnedDatum::Null)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Ok(())
  }
}

fn greet<H: PluginHost + ?Sized>(arg_li: &[Datum<'_>], _ctx: &mut H) -> PluginResult<OwnedDatum> {
  let who = match arg_li.first() {
    Some(Datum::Text(text)) => *text,
    _ => "world",
  };
  Ok(OwnedDatum::Text(format!("hello, {who}!").into()))
}

/// Per-core counter holding `Rc`/`Cell` state; the factory rebuilds it on every worker core.
struct TickPlugin {
  next: Rc<Cell<i64>>,
}

impl PgPlugin for TickPlugin {
  fn manifest(&self) -> &PluginManifest {
    static MANIFEST: PluginManifest =
      PluginManifest::static_simple("tick_ext", "1.0", "Custom per-core state plugin example");
    &MANIFEST
  }

  fn func_li(&self) -> &'static [SpiPluginFuncDef] {
    const FUNCS: &[SpiPluginFuncDef] =
      &[
        SpiPluginFuncDef::static_scalar("tick_ext", &[], SqlType::Int8)
          .with_volatility(PluginVolatility::Volatile),
      ];
    FUNCS
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    if name == "tick_ext" {
      let value = self.next.get() + 1;
      self.next.set(value);
      return Ok(OwnedDatum::Int8(value));
    }
    Ok(OwnedDatum::Null)
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    _name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Ok(())
  }
}

fn main() -> ExitCode {
  ServerApp::new()
    .with_module(PgModule)
    .with_auto_plugin(HelloPlugin)
    .with_auto_plugin_factory(|| TickPlugin {
      next: Rc::new(Cell::new(0)),
    })
    .run_cli()
}
