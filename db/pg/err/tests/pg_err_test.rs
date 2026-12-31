//! PostgreSQL diagnostic catalogue, canonical constructor and OID coverage.

use anydb_base::{Oid, OidMap, PG_ERR_TABLE, PgDiag, lookup_condition};
use anydb_pg_err::{
  BUILTIN_FUNC_LI, PgErr, builtin_func_name, lookup_errmsg_sqlstate, lookup_sqlstate,
};
use anydb_spi_type::SqlType;

/// Every live canonical constructor with the SQLSTATE PostgreSQL 19 raises.
fn constructor_li() -> Vec<(PgDiag, &'static str, bool)> {
  vec![
    (PgErr::relation_does_not_exist("orders"), "42P01", true),
    (PgErr::relation_already_exists("orders"), "42P07", true),
    (
      PgErr::on_conflict_select_requires_returning(),
      "42601",
      true,
    ),
    (PgErr::on_conflict_no_matching_constraint(), "42P10", true),
  ]
}

#[test]
fn canonical_constructor_carries_wire_field() {
  let diag = PgErr::relation_does_not_exist("orders").with_schema("public");
  assert_eq!(diag.sqlstate, "42P01");
  assert_eq!(diag.schema.as_deref(), Some("public"));
  assert_eq!(diag.table.as_deref(), Some("orders"));
  assert_eq!(diag.message, "relation \"orders\" does not exist");

  let diag = PgErr::relation_already_exists("orders")
    .with_position(14)
    .with_object("public", "orders", "id");
  assert_eq!(diag.sqlstate, "42P07");
  assert_eq!(diag.position, Some(14));
  assert_eq!(diag.schema.as_deref(), Some("public"));
  assert_eq!(diag.column.as_deref(), Some("id"));
}

#[test]
fn constructor_sqlstate_matches_catalogue() {
  for (diag, sqlstate, in_catalogue) in constructor_li() {
    assert_eq!(diag.sqlstate, sqlstate, "message: {}", diag.message);
    #[cfg(feature = "errmsg-lookup")]
    {
      let looked_up = lookup_errmsg_sqlstate(&diag.message);
      if in_catalogue {
        assert_eq!(
          looked_up,
          Some(sqlstate),
          "message missing from the catalogue: {}",
          diag.message
        );
      }
    }
    #[cfg(not(feature = "errmsg-lookup"))]
    {
      let _ = in_catalogue;
      assert_eq!(lookup_errmsg_sqlstate(&diag.message), None);
    }
  }
}

#[test]
fn condition_lookup_uses_pg19_catalogue() {
  assert_eq!(lookup_sqlstate("data_exception"), Some("22000"));
  assert_eq!(lookup_sqlstate("DATA_EXCEPTION"), Some("22000"));
  assert_eq!(
    lookup_sqlstate("string_data_right_truncation"),
    Some("22001")
  );
  assert_eq!(
    lookup_sqlstate("modifying_sql_data_not_permitted"),
    Some("2F002")
  );
  assert_eq!(lookup_sqlstate("null_value_not_allowed"), Some("22004"));
  assert_eq!(lookup_sqlstate("not_a_condition"), None);
  assert_eq!(
    lookup_condition("22001"),
    Some("string_data_right_truncation")
  );
  assert_eq!(lookup_condition("00000"), Some("successful_completion"));
  assert_eq!(lookup_condition("ZZ999"), None);
  for def in PG_ERR_TABLE {
    if !def.spec_name.is_empty() && def.spec_name != "string_data_right_truncation" {
      let resolved = lookup_sqlstate(def.spec_name);
      assert!(resolved.is_some(), "missing condition {}", def.spec_name);
    }
  }
}

#[test]
fn oid_map_matches_pg19_catalogue() {
  for sql_type in SqlType::list() {
    assert_eq!(OidMap::from_oid(OidMap::oid(sql_type)), Some(sql_type));
    let Some(array_oid) = OidMap::array_oid(sql_type) else {
      continue;
    };
    assert_eq!(OidMap::element_type(array_oid), Some(sql_type));
  }
  assert_eq!(OidMap::EXT_BASE, 0x6869_0000);
  assert_eq!(OidMap::ARRAY_EXT_BASE, OidMap::EXT_BASE + 0x100);
  assert_eq!(OidMap::VECTOR, OidMap::EXT_BASE + 8);
  assert!(OidMap::is_extension(SqlType::Int1));
  assert!(OidMap::is_extension(SqlType::Uint128));
  assert!(!OidMap::is_extension(SqlType::Int4));
  for (sql_type, want) in [
    (SqlType::Int8, 20),
    (SqlType::Timestamp, 1_114),
    (SqlType::Uuid, 2_950),
  ] {
    assert_eq!(OidMap::oid(sql_type), Oid(want));
    assert_eq!(OidMap::from_oid(Oid(want)), Some(sql_type));
  }

  // PostgreSQL 14-19 stock OIDs that the old table omitted.
  assert_eq!(OidMap::ANY_MULTI_RANGE, 4_537);
  assert_eq!(OidMap::ANY_COMPATIBLE_MULTI_RANGE, 4_538);
  assert_eq!(OidMap::OID8, 6_437);
  assert_eq!(OidMap::REGDATABASE, 6_490);
  // 210 belongs to `_pg_type`; the removed smgr type must not claim it.
  assert_ne!(OidMap::PG_NODE_TREE, 210);

  // Standard PostgreSQL array OIDs.
  assert_eq!(OidMap::BOOL_ARRAY, 1_000);
  assert_eq!(OidMap::INT4_ARRAY, 1_007);
  assert_eq!(OidMap::TEXT_ARRAY, 1_009);
  assert_eq!(OidMap::INT8_ARRAY, 1_016);
  assert_eq!(OidMap::ACL_ITEM_ARRAY, 1_034);
  assert_eq!(OidMap::NUMERIC_ARRAY, 1_231);
}

#[test]
fn aclitem_array_oid_and_storage_match_pg_type() {
  let array_oid = Oid(1_034);
  assert_eq!(OidMap::oid(SqlType::AclItemArray), array_oid);
  assert_eq!(OidMap::from_oid(array_oid), Some(SqlType::AclItemArray));
  assert_eq!(OidMap::array_oid(SqlType::AclItem), Some(array_oid));
  assert_eq!(OidMap::element_type(array_oid), Some(SqlType::AclItem));

  let meta = OidMap::meta(SqlType::AclItemArray);
  assert_eq!(meta.oid, 1_034);
  assert_eq!(meta.elem_oid, 1_033);
  assert_eq!(meta.len, -1);
  assert_eq!(meta.align, 'i');
  assert!(!meta.byval);
}

#[test]
fn class_indexed_catalogue_covers_every_sqlstate() {
  let mut prev = "";
  for def in PG_ERR_TABLE {
    assert_eq!(def.sqlstate.len(), 5, "{}", def.sqlstate);
    assert!(def.sqlstate > prev, "catalogue order at {}", def.sqlstate);
    prev = def.sqlstate;
    let want = (!def.spec_name.is_empty()).then_some(def.spec_name);
    assert_eq!(
      lookup_condition(def.sqlstate),
      want,
      "class lookup for {}",
      def.sqlstate
    );
  }
  for code in ["2201", "2201x", "22p01", "ZZ999", ""] {
    assert_eq!(lookup_condition(code), None, "{code}");
  }
}

#[test]
fn builtin_names_are_sorted_and_resolvable() {
  assert!(BUILTIN_FUNC_LI.windows(2).all(|pair| pair[0] < pair[1]));
  for &name in BUILTIN_FUNC_LI {
    assert_eq!(builtin_func_name(name), Some(name));
  }
  assert_eq!(builtin_func_name("CURRENT_ORG"), Some("current_org"));
}
