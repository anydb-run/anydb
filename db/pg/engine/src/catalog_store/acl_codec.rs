//! `icode` codecs for table/object ACL grants and object ownership records.

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TimeoutBudget};
use anydb_catalog::{Catalog, MetaKind, MetaObject, meta_object_key};
use anydb_spi_kv::KvStore;

use super::{
  codec::corrupt,
  ext_codec::{DecodedExtPayload, decode_ext_payload},
};
use crate::{
  Result,
  engine::{
    ColAclPayload, ObjAclKind, ObjAclPayload, ObjOwnerPayload, TableAclGrant, TableAclPayload,
    seed_id,
  },
};

const ACL_SCHEMA_ID: SchemaId = SchemaId::new(0);

pub(super) fn acl_object_id(namespace: &str, name: &str) -> u64 {
  u64::MAX - seed_id(namespace, name)
}

pub(super) fn acl_raw_key(
  org_id: OrgId,
  db_id: DatabaseId,
  schema_id: SchemaId,
  object_id: u64,
) -> Vec<u8> {
  meta_object_key(
    MetaKind::Extension.table_id(),
    org_id.get(),
    db_id.get(),
    schema_id.get(),
    object_id,
  )
}

pub(super) fn obj_owner_identity(kind: ObjAclKind, obj_id: u64) -> (String, u64) {
  let name = format!("own:o:{}:{obj_id}", kind.tag());
  let key_id = acl_object_id("acl:owner", &name);
  (name, key_id)
}

#[derive(Debug, Default, icode::Encode, icode::Decode)]
pub(super) struct AclGrantWire(pub u64, pub u16, pub u16, pub u64);

pub(super) type TableAclWire = (u64, Vec<AclGrantWire>);
pub(super) type ColAclWire = (u64, u32, Vec<AclGrantWire>);
pub(super) type ObjAclWire = (u8, u64, Vec<AclGrantWire>);
pub(super) type ObjOwnerWire = (u8, u64, u64);

fn to_grants(li: &[TableAclGrant]) -> Vec<AclGrantWire> {
  li.iter()
    .map(|g| {
      AclGrantWire(
        g.role_id.get(),
        g.bits,
        g.grant_option_bits,
        g.grantor.get(),
      )
    })
    .collect()
}

fn from_grants(li: Vec<AclGrantWire>) -> Result<Vec<TableAclGrant>> {
  li.into_iter()
    .map(|g| {
      if g.2 & !g.1 != 0 {
        return Err(corrupt("grant_option_bits exceed granted privilege bits"));
      }
      Ok(TableAclGrant {
        role_id: RoleId::new(g.0),
        bits: g.1,
        grant_option_bits: g.2,
        grantor: RoleId::new(g.3),
      })
    })
    .collect()
}

pub(super) fn table_acl_to_wire(a: &TableAclPayload) -> TableAclWire {
  (a.table_id.get(), to_grants(&a.grant_li))
}

pub(super) fn table_acl_from_wire((tid, li): TableAclWire) -> Result<TableAclPayload> {
  Ok(TableAclPayload {
    table_id: TableId::new(tid),
    grant_li: from_grants(li)?,
  })
}

pub(super) fn col_acl_to_wire(a: &ColAclPayload) -> ColAclWire {
  (a.table_id.get(), a.col_id.get(), to_grants(&a.grant_li))
}

pub(super) fn col_acl_from_wire((tid, cid, li): ColAclWire) -> Result<ColAclPayload> {
  Ok(ColAclPayload {
    table_id: TableId::new(tid),
    col_id: ColId::new(cid),
    grant_li: from_grants(li)?,
  })
}

pub(super) fn obj_acl_to_wire(a: &ObjAclPayload) -> ObjAclWire {
  (a.kind.tag(), a.obj_id, to_grants(&a.grant_li))
}

pub(super) fn obj_acl_from_wire((k, id, li): ObjAclWire) -> Result<ObjAclPayload> {
  let kind = ObjAclKind::from_tag(k).ok_or_else(|| corrupt("invalid object acl kind"))?;
  Ok(ObjAclPayload {
    kind,
    obj_id: id,
    grant_li: from_grants(li)?,
  })
}

pub(super) fn obj_owner_to_wire(o: &ObjOwnerPayload) -> ObjOwnerWire {
  (o.kind.tag(), o.obj_id, o.owner_role_id.get())
}

pub(super) fn obj_owner_from_wire((k, id, owner): ObjOwnerWire) -> Result<ObjOwnerPayload> {
  let kind = ObjAclKind::from_tag(k).ok_or_else(|| corrupt("invalid object owner kind"))?;
  Ok(ObjOwnerPayload {
    kind,
    obj_id: id,
    owner_role_id: RoleId::new(owner),
  })
}

/// Reads the authoritative persisted owner role of one non-table object from KV.
pub(crate) async fn get_obj_owner<B: KvStore + Clone + 'static>(
  catalog: &Catalog<B>,
  org_id: OrgId,
  db_id: DatabaseId,
  kind: ObjAclKind,
  obj_id: u64,
  budget: TimeoutBudget,
) -> Result<Option<RoleId>> {
  let (_, key_id) = obj_owner_identity(kind, obj_id);
  let key = acl_raw_key(org_id, db_id, ACL_SCHEMA_ID, key_id);
  let Some(raw) = catalog.get_raw(&key, budget).await? else {
    return Ok(None);
  };
  let obj = MetaObject::decode(&raw)?;
  match decode_ext_payload(&obj)? {
    DecodedExtPayload::ObjOwner(owner) => Ok(Some(owner.owner_role_id)),
    _ => Err(corrupt("invalid object owner payload")),
  }
}
