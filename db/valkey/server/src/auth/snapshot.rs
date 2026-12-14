//! Authoritative tenant snapshot installation and refresh.

use anydb_base::EngineKind;
use anydb_tenant::{AclRecord, ConnLeaseStore, TenantLoader, TenantSnapshot};

use super::{ResidentRoleInfo, TenantMetaInfo, ValkeyAuth};
use crate::{acl::AclPolicy, error::Error};

impl<L: TenantLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Installs one `<prefix>_sys` snapshot and indexes its Valkey ACL rows.
  ///
  /// A replacement snapshot first drops every indexed binding and runtime user
  /// of the same tenant, so a revoked pattern can never survive a reload.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted ACL clause is invalid, and
  /// leaves the indexed state untouched in that case.
  pub fn install_snapshot(&self, snapshot: TenantSnapshot) -> Result<(), Error> {
    let tenant_name = snapshot.meta.name.clone();
    let tenant_id = snapshot.meta.tenant_id;
    let mut role_li = Vec::with_capacity(snapshot.role_li.len());
    let mut credential_li = Vec::with_capacity(snapshot.role_li.len());
    for role in &snapshot.role_li {
      if role.engine != EngineKind::Valkey {
        continue;
      }
      let acl_li: Vec<AclRecord> = snapshot
        .acl_li
        .iter()
        .filter(|acl| acl.engine == EngineKind::Valkey && acl.role_id == role.role_id)
        .cloned()
        .collect();
      // Validate every persisted clause before the snapshot becomes visible.
      let _ = AclPolicy::try_from_record_li(&acl_li)?;
      role_li.push((role.name.clone(), role.role_id));
      credential_li.push((
        role.name.clone(),
        ResidentRoleInfo {
          credential: role.credential.clone(),
          can_login: role.can_login,
        },
      ));
    }
    {
      let mut slot = self.role_id_map.borrow_mut();
      slot.retain(|(tenant, _), _| tenant != &tenant_name);
      for (role_name, role_id) in role_li {
        slot.insert((tenant_name.clone(), role_name), role_id);
      }
    }
    {
      let mut slot = self.role_info_map.borrow_mut();
      slot.retain(|(tenant, _), _| tenant != &tenant_name);
      for (role_name, info) in credential_li {
        slot.insert((tenant_name.clone(), role_name), info);
      }
    }
    let _ = self
      .tenant_map
      .borrow_mut()
      .insert(tenant_name.clone(), tenant_id);
    let _ = self.tenant_meta_map.borrow_mut().insert(
      tenant_name.clone(),
      TenantMetaInfo::from_snapshot(&snapshot),
    );
    let _ = self
      .tenant_snapshot_map
      .borrow_mut()
      .insert(tenant_id, snapshot.clone());
    // A reloaded snapshot may carry different ACL clauses for the same role,
    // so the shared policy of that tenant is dropped and rebuilt on demand.
    let _ = self
      .policy_map
      .borrow_mut()
      .remove_where(|(tenant, _), _| *tenant == tenant_id);
    self.plane.install_snapshot(snapshot);
    Ok(())
  }
}
