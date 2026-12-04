//! Example custom Rust `PgPlugin` wired in `main.rs` via `ServerApp` ("Rust-as-config").

use std::process::ExitCode;

use anydb_base::{OwnedDatum, SqlType};
use anydb_srv::{PgPlugin, PluginCallCtx, PluginFuncDef, PluginManifest, ServerApp};

#[derive(Clone, Default)]
struct HelloPlugin;

impl PgPlugin for HelloPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest::simple("hello_ext", "1.0", "Custom Rust plugin example")
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![PluginFuncDef::scalar_fn(
      "hello_ext",
      vec![SqlType::Text],
      SqlType::Text,
      greet,
    )]
  }
}

fn greet(
  args: &[OwnedDatum],
  _ctx: &mut dyn PluginCallCtx,
) -> anydb_plugin_spi::Result<OwnedDatum> {
  let who = match &args[0] {
    OwnedDatum::Text(s) => s.as_str(),
    _ => "world",
  };
  Ok(OwnedDatum::Text(format!("hello, {who}!").into()))
}

fn main() -> ExitCode {
  ServerApp::new().with_auto_plugin(HelloPlugin).run_cli()
}
