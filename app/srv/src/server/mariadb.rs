//! MariaDB listener assembly for one worker core.
//!
//! The protocol server is fully generic over its storage backend, but the
//! production daemon has no real-cluster adapter that binds it to the
//! configured PD/TiKV keyspace. Enabling the MariaDB listener on `anydbd`
//! therefore fails loudly instead of serving an uninitialised engine. The
//! standalone development binary injects its own adapter.

use super::ModuleCtx;
use crate::{
  error::{Error, Result},
  server::bootstrap::ListenerHandle,
};

/// Rejects a MariaDB listener because no real-cluster adapter is implemented.
pub(crate) fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<ListenerHandle>> {
  // Consume the shared context so it stays live in this build.
  let _ = (
    ctx.cfg,
    ctx.engine_cfg,
    ctx.scope,
    ctx.cluster_node_id,
    ctx.core_id,
    ctx.stop,
    ctx.stat_li,
  );
  Err(Error::Invalid(String::from(
    "the real-cluster MariaDB adapter is not implemented",
  )))
}
