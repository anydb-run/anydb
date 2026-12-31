//! Cluster-global compute-node identifier allocation.

use anydb_base::LeaseOwnerId;
pub use anydb_base::pid_node_field;

use crate::error::{Error, Result};

/// Builds one cluster-global compute-node identifier.
///
/// The full identity and its wire PID projection must both be nonzero.
/// Deployments can assign an explicit node ID to resolve projection collisions.
///
/// # Errors
///
/// Returns [`Error::Runtime`] when the operating-system CSPRNG is unavailable
/// or repeatedly yields an id with a zero pid projection.
pub fn unique_node_id() -> Result<u32> {
  for _ in 0..8 {
    let raw = LeaseOwnerId::generate()
      .map_err(|err| Error::runtime(err.to_string()))?
      .get();
    let mut bytes = [0_u8; 4];
    bytes.copy_from_slice(&raw[..4]);
    let node_id = u32::from_le_bytes(bytes);
    if node_id != 0 && pid_node_field(node_id) != 0 {
      return Ok(node_id);
    }
  }
  Err(Error::runtime(
    "operating-system CSPRNG repeated a node id with a zero pid projection",
  ))
}
