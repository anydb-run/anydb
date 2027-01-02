//! `r4e3c` regression tests for real `aclitem[]` catalog columns, `pg_default_acl`, and `aclexplode`.

#[path = "common/role_fixture.rs"]
mod role_fixture;

use core::slice;

use anydb_base::{
  DatabaseId, OBJ_ACL_SEQUENCE, OBJ_ACL_VIEW, OidMap, OrgId, OwnedDatum, RoleId, SchemaId, SqlArray,
};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_pg_sysview::{
  AclExplodeRow, DefaultAclMeta, Error, Lookup, MetaSource, PRIV_INSERT, PRIV_SELECT, PRIV_UPDATE,
  PublicationMeta, PublicationTableMeta, SessionAuth, SnapshotSource, SysContext,
  VirtualSysTableScan, eval_aclexplode, proc_by_name, relation_in, type_by_name,
};
use anydb_plan::SchemaSnapshot;
use anydb_spi_type::SqlType;
use role_fixture::role;

fn sys_ctx() -> SysContext {
  let session = SessionAuth::database_scoped(
    OrgId::new(1),
    DatabaseId::new(1),
    RoleId::new(10),
    "main_db",
    "org_a",
    "admin",
  );
  SysContext::new(session, 1_700_000_000, 1001)
}

#[test]
fn eleven_catalog_acl_columns_use_aclitem_array() {
  let aclitem = type_by_name("aclitem").expect("aclitem type");
  let aclitem_arr = type_by_name("_aclitem").expect("_aclitem type");
  assert_eq!(aclitem.oid, 1033);
  assert_eq!(aclitem.array, 1034);
  assert_eq!(aclitem_arr.oid, 1034);
  assert_eq!(aclitem_arr.elem, 1033);

  let expected_li = [
    ("pg_class", "relacl", true),
    ("pg_attribute", "attacl", true),
    ("pg_namespace", "nspacl", true),
    ("pg_database", "datacl", true),
    ("pg_default_acl", "defaclacl", false),
    ("pg_foreign_data_wrapper", "fdwacl", true),
    ("pg_foreign_server", "srvacl", true),
    ("pg_type", "typacl", true),
    ("pg_proc", "proacl", true),
    ("pg_language", "lanacl", true),
    ("pg_tablespace", "spcacl", true),
  ];
  for (rel_name, col_name, nullable) in expected_li {
    let spec = relation_in("pg_catalog", rel_name).expect(rel_name);
    let idx = spec.column_index(col_name).expect(col_name);
    let col = &spec.col_li[idx];
    assert_eq!(col.sql_type, SqlType::AclItemArray, "{rel_name}.{col_name}");
    assert_eq!(col.not_null, !nullable, "{rel_name}.{col_name} nullability");
  }
}

#[test]
fn pg_proc_aclexplode_matches_pg19_signature() {
  let proc_row = proc_by_name("aclexplode").expect("aclexplode");
  assert_eq!(proc_row.oid, 11_048);
  assert_eq!(proc_row.rettype, OidMap::RECORD);
  assert!(proc_row.retset());
  assert_eq!(proc_row.arg_li, &[1034]);
  assert_eq!(
    proc_row.all_arg_li,
    &[1034, OidMap::OID, OidMap::OID, OidMap::TEXT, OidMap::BOOL]
  );
  assert_eq!(proc_row.arg_mode_li, &['i', 'o', 'o', 'o', 'o']);
  assert_eq!(
    proc_row.arg_name_li,
    &[
      "acl",
      "grantor",
      "grantee",
      "privilege_type",
      "is_grantable"
    ]
  );
}

#[test]
fn relacl_and_aclexplode_handle_grant_option_public_and_quoting() {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.orders (id int4 PRIMARY KEY);")
    .expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    role(10, 10, "admin"),
    role(20, 16_500, "role_a"),
    role(30, 16_501, "bad role\"q"),
  ]);
  let table = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table");
  source.push_table_acl_grant(
    DatabaseId::new(1),
    table.meta.table_id,
    (
      RoleId::new(20),
      PRIV_SELECT | PRIV_INSERT,
      PRIV_INSERT,
      RoleId::new(10),
    ),
  );
  source.push_table_acl_grant(
    DatabaseId::new(1),
    table.meta.table_id,
    (RoleId::new(0), PRIV_SELECT, 0, RoleId::new(10)),
  );
  source.push_table_acl_grant(
    DatabaseId::new(1),
    table.meta.table_id,
    (RoleId::new(30), PRIV_UPDATE, 0, RoleId::new(10)),
  );

  let ctx = sys_ctx();
  let spec = relation_in("pg_catalog", "pg_class").expect("pg_class");
  let relname_idx = spec.column_index("relname").expect("relname");
  let relacl_idx = spec.column_index("relacl").expect("relacl");
  let row_li: Vec<_> = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none()).collect();
  let order_row = row_li
    .iter()
    .find(|row| matches!(&row[relname_idx], OwnedDatum::Text(n) if n.as_str() == "orders"))
    .expect("orders row");
  let OwnedDatum::Array(relacl_arr) = &order_row[relacl_idx] else {
    panic!("expected array relacl, got {:?}", order_row[relacl_idx]);
  };
  let arr_ref = relacl_arr.as_ref();
  let item_li: Vec<&str> = (0..arr_ref.len())
    .map(|idx| arr_ref.get_str(idx).expect("acl text"))
    .collect();
  assert_eq!(
    item_li,
    vec!["=r/admin", "role_a=a*r/admin", "\"bad role\"\"q\"=w/admin"]
  );

  let exploded = eval_aclexplode(&ctx, &source, slice::from_ref(&order_row[relacl_idx]))
    .expect("eval_aclexplode");
  assert_eq!(
    exploded,
    vec![
      AclExplodeRow {
        grantor: 10,
        grantee: 0,
        privilege_type: "SELECT",
        is_grantable: false,
      },
      AclExplodeRow {
        grantor: 10,
        grantee: 16_500,
        privilege_type: "INSERT",
        is_grantable: true,
      },
      AclExplodeRow {
        grantor: 10,
        grantee: 16_500,
        privilege_type: "SELECT",
        is_grantable: false,
      },
      AclExplodeRow {
        grantor: 10,
        grantee: 16_501,
        privilege_type: "UPDATE",
        is_grantable: false,
      },
    ]
  );

  // Text literal parsing must match array parsing.
  let lit_row_li = eval_aclexplode(
    &ctx,
    &source,
    &[OwnedDatum::Text("{=r/admin,role_a=a*r/admin}".into())],
  )
  .expect("literal aclexplode");
  assert_eq!(lit_row_li.len(), 3);
}

#[test]
fn aclexplode_handles_null_empty_and_errors() {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4);").expect("snapshot");
  let source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![role(10, 10, "admin")]);
  let ctx = sys_ctx();

  assert!(
    eval_aclexplode(&ctx, &source, &[OwnedDatum::Null])
      .expect("null")
      .is_empty()
  );
  assert!(
    eval_aclexplode(
      &ctx,
      &source,
      &[OwnedDatum::Array(SqlArray::empty(SqlType::Text))]
    )
    .expect("empty arr")
    .is_empty()
  );
  assert!(
    eval_aclexplode(&ctx, &source, &[OwnedDatum::Text("{}".into())])
      .expect("empty literal")
      .is_empty()
  );

  let null_elem_arr = SqlArray::from_owned_slice(SqlType::Text, &[OwnedDatum::Null]).expect("arr");
  let err = eval_aclexplode(&ctx, &source, &[OwnedDatum::Array(null_elem_arr)])
    .expect_err("NULL element in aclitem[] must fail");
  assert!(
    matches!(err, Error::InvalidArgument { .. }),
    "expected InvalidArgument, got {err:?}"
  );
  let err = eval_aclexplode(&ctx, &source, &[OwnedDatum::Text("{bad}".into())])
    .expect_err("malformed aclitem literal must fail");
  assert!(
    matches!(err, Error::InvalidArgument { .. }),
    "expected InvalidArgument, got {err:?}"
  );
  let err = eval_aclexplode(
    &ctx,
    &source,
    &[OwnedDatum::Text("{=r/missing_role}".into())],
  )
  .expect_err("missing grantor role must fail");
  assert!(
    matches!(err, Error::InvalidArgument { .. }),
    "expected InvalidArgument, got {err:?}"
  );
}

#[test]
fn pg_default_acl_formats_grouped_non_null_defaclacl() {
  let snapshot = SchemaSnapshot::from_ddl("CREATE TABLE public.t (id int4);").expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot)
    .with_role_li(vec![role(10, 10, "admin"), role(20, 16_500, "role_a")]);
  source.push_default_acl(
    DatabaseId::new(1),
    DefaultAclMeta {
      owner_id: RoleId::new(10),
      schema_id: SchemaId::new(1),
      obj_kind: 0,
      grantee_id: RoleId::new(20),
      bits: PRIV_SELECT,
    },
  );
  source.push_default_acl(
    DatabaseId::new(1),
    DefaultAclMeta {
      owner_id: RoleId::new(10),
      schema_id: SchemaId::new(1),
      obj_kind: 0,
      grantee_id: RoleId::new(0),
      bits: PRIV_INSERT,
    },
  );
  let ctx = sys_ctx();
  let spec = relation_in("pg_catalog", "pg_default_acl").expect("pg_default_acl");
  let objtype_idx = spec.column_index("defaclobjtype").expect("defaclobjtype");
  let acl_idx = spec.column_index("defaclacl").expect("defaclacl");
  let row_li: Vec<_> = VirtualSysTableScan::new(spec, &source, &ctx, Lookup::none()).collect();
  assert_eq!(row_li.len(), 1);
  assert_eq!(row_li[0][objtype_idx], OwnedDatum::Text("r".into()));
  let OwnedDatum::Array(arr) = &row_li[0][acl_idx] else {
    panic!("expected defaclacl array");
  };
  let arr_ref = arr.as_ref();
  let item_li: Vec<&str> = (0..arr_ref.len())
    .map(|idx| arr_ref.get_str(idx).expect("acl item"))
    .collect();
  assert_eq!(item_li, vec!["=a/admin", "role_a=r/admin"]);
}

#[test]
fn gv6_115_pub_rel_and_default_acl_oids_avoid_real_collision_and_drift() {
  let snapshot =
    SchemaSnapshot::from_ddl("CREATE TABLE public.t1 (id int4); CREATE TABLE public.t2 (id int4);")
      .expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    role(10, 10, "admin"),
    role(20, 16_500, "role_a"),
    role(30, 16_501, "role_b"),
  ]);
  let t1_oid = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("t1")
    .meta
    .pg_oid;
  let t2_oid = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 1)
    .expect("t2")
    .meta
    .pg_oid;
  let pub1_oid = t1_oid.max(t2_oid) + 100;
  let pub2_oid = pub1_oid + 1;
  source = source.with_publication_li(vec![
    PublicationMeta {
      oid: pub1_oid,
      name: String::from("pub1"),
      owner_oid: 10,
      all_tables: false,
      table_li: vec![
        PublicationTableMeta {
          schema: String::from("public"),
          name: String::from("t1"),
          attnames: None,
          rowfilter: None,
        },
        PublicationTableMeta {
          schema: String::from("public"),
          name: String::from("t2"),
          attnames: None,
          rowfilter: None,
        },
      ],
    },
    PublicationMeta {
      oid: pub2_oid,
      name: String::from("pub2"),
      owner_oid: 10,
      all_tables: false,
      table_li: vec![PublicationTableMeta {
        schema: String::from("public"),
        name: String::from("t1"),
        attnames: None,
        rowfilter: None,
      }],
    },
  ]);

  let ctx = sys_ctx();
  let pr_spec = relation_in("pg_catalog", "pg_publication_rel").expect("pg_publication_rel");
  let pr_oid_col = pr_spec.column_index("oid").expect("oid");
  let pr_rows = VirtualSysTableScan::new(pr_spec, &source, &ctx, Lookup::none()).collect();
  assert_eq!(pr_rows.len(), 3);
  let mut pr_oids = Vec::with_capacity(3);
  for row in &pr_rows {
    let OwnedDatum::Oid(oid) = row[pr_oid_col] else {
      panic!("expected Oid datum");
    };
    assert_ne!(oid, pub1_oid);
    assert_ne!(oid, pub2_oid);
    assert_ne!(oid, t1_oid);
    assert_ne!(oid, t2_oid);
    assert_eq!(
      VirtualSysTableScan::new(pr_spec, &source, &ctx, Lookup::by_oid(oid))
        .collect()
        .len(),
      1
    );
    pr_oids.push(oid);
  }
  pr_oids.sort_unstable();
  assert!(pr_oids.windows(2).all(|w| w[0] != w[1]));

  // Default ACL OIDs stay invariant when earlier entries are dropped.
  let entry1 = DefaultAclMeta {
    owner_id: RoleId::new(10),
    schema_id: SchemaId::new(1),
    obj_kind: 0,
    grantee_id: RoleId::new(20),
    bits: PRIV_SELECT,
  };
  let entry2 = DefaultAclMeta {
    owner_id: RoleId::new(30),
    schema_id: SchemaId::new(1),
    obj_kind: 1,
    grantee_id: RoleId::new(20),
    bits: PRIV_SELECT,
  };
  let mut both_src = source.clone();
  both_src.push_default_acl(DatabaseId::new(1), entry1);
  both_src.push_default_acl(DatabaseId::new(1), entry2);
  let da_spec = relation_in("pg_catalog", "pg_default_acl").expect("pg_default_acl");
  let da_oid_col = da_spec.column_index("oid").expect("oid");
  let da_role_col = da_spec.column_index("defaclrole").expect("defaclrole");
  let both_rows = VirtualSysTableScan::new(da_spec, &both_src, &ctx, Lookup::none()).collect();
  assert_eq!(both_rows.len(), 2);
  let entry2_oid_before = both_rows
    .iter()
    .find(|row| row[da_role_col] == OwnedDatum::Oid(16_501))
    .map(|row| row[da_oid_col].clone())
    .expect("entry2 row");

  let mut second_only_src = source;
  second_only_src.push_default_acl(DatabaseId::new(1), entry2);
  let after_rows =
    VirtualSysTableScan::new(da_spec, &second_only_src, &ctx, Lookup::none()).collect();
  assert_eq!(after_rows.len(), 1);
  assert_eq!(after_rows[0][da_oid_col], entry2_oid_before);
}

#[test]
fn gv6_116_object_owners_match_explicit_owner_not_schema_owner() {
  let snapshot = SchemaSnapshot::from_ddl(
    "CREATE TABLE public.orders (id int4);
     CREATE VIEW public.v_orders AS SELECT id FROM public.orders;
     CREATE SEQUENCE public.s_orders;",
  )
  .expect("snapshot");
  let mut source = SnapshotSource::from_snapshot(&snapshot).with_role_li(vec![
    role(1, 10, "schema_owner"),
    role(10, 10_010, "admin"),
    role(20, 16_500, "bob"),
  ]);
  let mut table = source
    .table_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("table");
  table.meta.owner = RoleId::new(20);
  let view = source
    .view_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("view");
  let seq = source
    .sequence_at(OrgId::new(1), DatabaseId::new(1), 0)
    .expect("sequence");
  source.set_obj_owner(
    DatabaseId::new(1),
    OBJ_ACL_VIEW,
    u64::from(view.view_id),
    RoleId::new(20),
  );
  source.set_obj_owner(
    DatabaseId::new(1),
    OBJ_ACL_SEQUENCE,
    u64::from(seq.pg_oid.get()),
    RoleId::new(20),
  );
  source = source.with_view_definition_for(
    DatabaseId::new(1),
    view.view_id,
    "SELECT id FROM public.orders",
  );
  // Overwrite table with bob owner viaSnapshot rebuild (keep all other fields).
  let db = source
    .database_by_id(OrgId::new(1), DatabaseId::new(1))
    .expect("db");
  let schema = source
    .schema_by_id(OrgId::new(1), DatabaseId::new(1), table.meta.schema_id)
    .expect("schema");
  let mut explicit_src = SnapshotSource::new(
    OrgId::new(1),
    vec![db],
    vec![schema],
    vec![table],
    vec![view.clone()],
    vec![seq.clone()],
  )
  .with_role_li(vec![
    role(1, 10, "schema_owner"),
    role(10, 10_010, "admin"),
    role(20, 16_500, "bob"),
  ])
  .with_view_definition_for(
    DatabaseId::new(1),
    view.view_id,
    "SELECT id FROM public.orders",
  );
  explicit_src.set_obj_owner(
    DatabaseId::new(1),
    OBJ_ACL_VIEW,
    u64::from(view.view_id),
    RoleId::new(20),
  );
  explicit_src.set_obj_owner(
    DatabaseId::new(1),
    OBJ_ACL_SEQUENCE,
    u64::from(seq.pg_oid.get()),
    RoleId::new(20),
  );

  let ctx = sys_ctx();
  let cls_spec = relation_in("pg_catalog", "pg_class").expect("pg_class");
  let cls_name = cls_spec.column_index("relname").expect("relname");
  let cls_owner = cls_spec.column_index("relowner").expect("relowner");
  let cls_rows = VirtualSysTableScan::new(cls_spec, &explicit_src, &ctx, Lookup::none()).collect();
  for rel in ["orders", "v_orders", "s_orders"] {
    let row = cls_rows
      .iter()
      .find(|r| r[cls_name] == OwnedDatum::Text(rel.into()))
      .expect("pg_class row");
    assert_eq!(row[cls_owner], OwnedDatum::Oid(16_500), "{rel} relowner");
  }

  for (rel, view_name, col_name) in [
    ("orders", "pg_tables", "tableowner"),
    ("v_orders", "pg_views", "viewowner"),
    ("v_orders", "pg_matviews", "matviewowner"),
    ("s_orders", "pg_sequences", "sequenceowner"),
  ] {
    let spec = relation_in("pg_catalog", view_name).expect(view_name);
    let col_idx = spec.column_index(col_name).expect(col_name);
    let rows = VirtualSysTableScan::new(spec, &explicit_src, &ctx, Lookup::none()).collect();
    assert_eq!(rows.len(), 1, "{view_name} {rel}");
    assert_eq!(
      rows[0][col_idx],
      OwnedDatum::Text("bob".into()),
      "{view_name}.{col_name}"
    );
  }
}
